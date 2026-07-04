# Content Trend Radar — Phase 2 Build Guide
## Weeks 9–16 · SBERT Embeddings → HDBSCAN Clustering → Social Spiders → Opportunity Engine → Auth

---

## What Phase 2 Builds

| Week | Focus |
|------|-------|
| W9  | SBERT embedder worker — batch-embed all `content_items`, fill `embedding` column |
| W10 | HDBSCAN clusterer — replace keyword grouping with semantic clusters in `trend_clusters` |
| W10 | Upgraded trend scorer — cluster-aware velocity, momentum, source diversity |
| W11 | Instagram spider (Playwright), TikTok Discover spider |
| W12 | Audio trend tracker, cross-platform lag engine (Shorts → Reels → TikTok) |
| W13 | Opportunity Engine — regional gap detection, `opportunities` table |
| W14 | Alert Service — email on spike via Resend |
| W15 | JWT auth on API, user tier enforcement, `api_key` header support |
| W16 | Real language detection, percentile engagement normalization, end-to-end Phase 2 tests |

**Schema changes in Phase 2:** Zero. Every table, column, and index was created in Phase 1 `init.sql`. Phase 2 only fills columns that were left empty (`embedding`, `cluster_id`, `embedding_model`, `needs_embedding`, `topics`). Three new tables are added via a safe migration script.

**New services in Phase 2:**
- `services/embedder/` — SBERT worker
- `services/clusterer/` — HDBSCAN + label generation
- `services/opportunity_engine/` — regional gap detection
- `services/alert_service/` — email alerts via Resend
- New spiders in `services/collector/spiders/` — Instagram, TikTok, audio tracker

---

## Repo Structure Additions (Phase 2 only)

```
content-trend-radar/
├── services/
│   ├── collector/
│   │   └── spiders/
│   │       ├── instagram_spider.py      ← NEW
│   │       ├── tiktok_spider.py         ← NEW
│   │       └── audio_tracker.py         ← NEW
│   ├── embedder/                        ← NEW SERVICE
│   │   ├── worker.py
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   ├── clusterer/                       ← NEW SERVICE
│   │   ├── clusterer.py
│   │   ├── labeler.py
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   ├── opportunity_engine/              ← NEW SERVICE
│   │   ├── engine.py
│   │   ├── detectors.py
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   ├── alert_service/                   ← NEW SERVICE
│   │   ├── alerter.py
│   │   ├── templates.py
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   ├── processor/
│   │   └── consumer.py                  ← UPGRADE: real langdetect, flag needs_embedding
│   ├── trend_engine/
│   │   └── scorer.py                   ← UPGRADE: cluster-aware scoring
│   └── api/
│       ├── routers/
│       │   ├── opportunities.py        ← NEW ROUTER
│       │   └── auth.py                 ← NEW ROUTER
│       └── middleware/
│           └── auth.py                 ← NEW: JWT + API key middleware
├── infra/
│   └── db/
│       └── migrate_p2.sql              ← NEW: adds new tables + indexes
└── shared/
    └── models/
        └── alert.py                    ← NEW: alert model
```

---

## DB Migration — Run Before Anything Else

`infra/db/migrate_p2.sql` — safe to run on a live database. All statements are additive.

```sql
-- infra/db/migrate_p2.sql
-- Phase 2 migration. All ADD/CREATE IF NOT EXISTS — safe to re-run.

-- Indexes for embedder worker queue
CREATE INDEX IF NOT EXISTS ci_needs_embedding_idx
  ON content_items (needs_embedding, created_at DESC)
  WHERE needs_embedding = TRUE;

-- GIN indexes for opportunity engine queries
CREATE INDEX IF NOT EXISTS ci_topics_idx   ON content_items USING gin(topics);
CREATE INDEX IF NOT EXISTS ci_hashtags_idx ON content_items USING gin(hashtags);
CREATE INDEX IF NOT EXISTS ci_keywords_idx ON content_items USING gin(keywords);

-- Mark all existing items as needing embedding
UPDATE content_items SET needs_embedding = TRUE WHERE embedding IS NULL;

-- New sources in pipeline_health
INSERT INTO pipeline_health (source) VALUES
  ('instagram'), ('tiktok'), ('audio_tracker')
ON CONFLICT (source) DO NOTHING;

-- Audio trends table
CREATE TABLE IF NOT EXISTS audio_trends (
  id            SERIAL PRIMARY KEY,
  audio_name    TEXT NOT NULL,
  platform      TEXT NOT NULL,
  use_count     INTEGER DEFAULT 0,
  growth_rate   FLOAT DEFAULT 0,
  first_seen_at TIMESTAMPTZ DEFAULT NOW(),
  last_seen_at  TIMESTAMPTZ DEFAULT NOW(),
  sample_urls   TEXT[],
  UNIQUE(audio_name, platform)
);
CREATE INDEX IF NOT EXISTS audio_trends_platform_idx ON audio_trends (platform, last_seen_at DESC);
CREATE INDEX IF NOT EXISTS audio_trends_growth_idx   ON audio_trends (growth_rate DESC);

-- Cross-platform signal tracking
CREATE TABLE IF NOT EXISTS cross_platform_signals (
  id              SERIAL PRIMARY KEY,
  cluster_id      INTEGER REFERENCES trend_clusters(id) ON DELETE CASCADE,
  source_platform TEXT NOT NULL,
  target_platform TEXT NOT NULL,
  lag_hours       FLOAT,
  signal_strength FLOAT,
  detected_at     TIMESTAMPTZ DEFAULT NOW()
);

-- User alert preferences
CREATE TABLE IF NOT EXISTS user_alerts (
  id         SERIAL PRIMARY KEY,
  user_id    UUID REFERENCES users(id) ON DELETE CASCADE,
  keyword    TEXT NOT NULL,
  min_score  FLOAT DEFAULT 60.0,
  regions    TEXT[] DEFAULT '{}',
  platforms  TEXT[] DEFAULT '{}',
  is_active  BOOLEAN DEFAULT TRUE,
  created_at TIMESTAMPTZ DEFAULT NOW(),
  UNIQUE(user_id, keyword)
);

-- Sent alerts dedup log
CREATE TABLE IF NOT EXISTS sent_alerts (
  id         SERIAL PRIMARY KEY,
  user_id    UUID REFERENCES users(id) ON DELETE CASCADE,
  cluster_id INTEGER,
  alert_type TEXT,
  sent_at    TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS sent_alerts_user_idx ON sent_alerts (user_id, sent_at DESC);
```

Apply:
```bash
psql $DATABASE_URL -f infra/db/migrate_p2.sql
```

---

## W9: Embedder Service

The embedder is a dedicated worker that runs continuously, picking up `content_items` rows where `needs_embedding = TRUE`, generating 384-dim SBERT vectors, and writing them back. It runs as a separate service so it can be moved to a GPU instance later without touching anything else.

### Embedder requirements.txt

`services/embedder/requirements.txt`:

```
sentence-transformers==2.7.0
torch==2.3.0
sqlalchemy[asyncio]==2.0.30
asyncpg==0.29.0
python-dotenv==1.0.1
sentry-sdk==2.3.1

-e ../../shared
```

`services/embedder/Dockerfile`:

```dockerfile
FROM python:3.11-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc libpq-dev && rm -rf /var/lib/apt/lists/*
COPY ../../shared /shared
RUN pip install -e /shared
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# Pre-download models at build time so cold starts are fast
RUN python -c "from sentence_transformers import SentenceTransformer; \
    SentenceTransformer('all-MiniLM-L6-v2'); \
    SentenceTransformer('paraphrase-multilingual-MiniLM-L12-v2')"
COPY . .
CMD ["python", "worker.py"]
```

### Embedder Worker

`services/embedder/worker.py`:

```python
"""
Embedder Worker — Phase 2

Polls content_items WHERE needs_embedding = TRUE.
Generates SBERT vectors and writes back to the embedding column.

Two models:
  English (language='en')    → all-MiniLM-L6-v2              (faster, 384-dim)
  Non-English                → paraphrase-multilingual-MiniLM-L12-v2 (384-dim)

Both produce 384-dim vectors — the hnsw index on content_items.embedding
works identically for both. normalize_embeddings=True ensures cosine similarity
is just a dot product between vectors.

Batch size: 64 per cycle. Cycle: 30s when queue empty, immediate when items exist.
"""
import asyncio
import json
import os
import signal

import sentry_sdk
from sentence_transformers import SentenceTransformer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

from shared.logger import get_logger

log = get_logger("embedder.worker")

if dsn := os.getenv("SENTRY_DSN"):
    sentry_sdk.init(dsn=dsn, traces_sample_rate=0.05)

engine = create_async_engine(
    os.environ["DATABASE_URL"], pool_size=5, pool_pre_ping=True
)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

BATCH_SIZE  = 64
CYCLE_SLEEP = 30
MODEL_EN    = "all-MiniLM-L6-v2"
MODEL_MULTI = "paraphrase-multilingual-MiniLM-L12-v2"

log.info("Loading SBERT models...")
_model_en    = SentenceTransformer(MODEL_EN)
_model_multi = SentenceTransformer(MODEL_MULTI)
log.info("SBERT models loaded")


def build_embed_text(title: str, body: str) -> str:
    """Title repeated 3× to upweight it, then body. Consistent with keyword extraction."""
    t = (title or "").strip()[:200]
    b = (body  or "").strip()[:400]
    return f"{t}. {t}. {t}. {b}".strip()


async def embed_batch(session: AsyncSession) -> int:
    rows = await session.execute(text("""
        SELECT id, title, body_text, language
        FROM content_items
        WHERE needs_embedding = TRUE
          AND embedding IS NULL
        ORDER BY created_at DESC
        LIMIT :batch
        FOR UPDATE SKIP LOCKED
    """), {"batch": BATCH_SIZE})
    items = rows.fetchall()
    if not items:
        return 0

    en_items    = [(r[0], r[1], r[2]) for r in items if (r[3] or "en") == "en"]
    multi_items = [(r[0], r[1], r[2]) for r in items if (r[3] or "en") != "en"]

    updates = []
    for item_group, model, model_name in [
        (en_items,    _model_en,    MODEL_EN),
        (multi_items, _model_multi, MODEL_MULTI),
    ]:
        if not item_group:
            continue
        texts = [build_embed_text(t, b) for _, t, b in item_group]
        try:
            vectors = model.encode(
                texts,
                batch_size=32,
                show_progress_bar=False,
                normalize_embeddings=True,
            )
        except Exception as e:
            log.error(f"SBERT encode failed: {e}")
            continue
        for (item_id, _, _), vec in zip(item_group, vectors):
            updates.append({
                "id":    str(item_id),
                "vec":   "[" + ",".join(f"{v:.6f}" for v in vec.tolist()) + "]",
                "model": model_name,
            })

    if not updates:
        return 0

    for u in updates:
        await session.execute(text("""
            UPDATE content_items
            SET embedding       = :vec::vector,
                embedding_model = :model,
                needs_embedding = FALSE
            WHERE id = :id::uuid
        """), u)
    await session.commit()
    log.info(f"Embedded {len(updates)} items ({len(en_items)} EN, {len(multi_items)} multilingual)")
    return len(updates)


async def main():
    log.info("Embedder worker starting")
    stop = asyncio.Event()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    while not stop.is_set():
        try:
            async with AsyncSessionLocal() as session:
                embedded = await embed_batch(session)
            await asyncio.sleep(0.5 if embedded > 0 else CYCLE_SLEEP)
        except Exception as e:
            log.error(f"Embedder cycle error: {e}")
            await asyncio.sleep(10)

    await engine.dispose()
    log.info("Embedder shutdown")


if __name__ == "__main__":
    asyncio.run(main())
```

---

## W10: Clusterer Service

HDBSCAN clusters the 384-dim SBERT embedding space of recent items. Clusters get written to `trend_clusters`. Each `content_item.cluster_id` is updated to point to its cluster.

### Clusterer requirements.txt

`services/clusterer/requirements.txt`:

```
hdbscan==0.8.38.post1
numpy==1.26.4
scikit-learn==1.4.2
sqlalchemy[asyncio]==2.0.30
asyncpg==0.29.0
apscheduler==3.10.4
python-dotenv==1.0.1
sentry-sdk==2.3.1

-e ../../shared
```

`services/clusterer/Dockerfile`:

```dockerfile
FROM python:3.11-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc g++ libpq-dev && rm -rf /var/lib/apt/lists/*
COPY ../../shared /shared
RUN pip install -e /shared
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
CMD ["python", "clusterer.py"]
```

### Label Generator

`services/clusterer/labeler.py`:

```python
"""
Generates human-readable labels for HDBSCAN clusters.
Uses keyword frequency across cluster members — no LLM needed.
"""
from collections import Counter

STOPWORDS = {
    "the","a","an","and","or","but","in","on","at","to","for","of","with",
    "by","from","is","are","was","were","be","been","being","have","has",
    "had","do","does","did","will","would","could","should","may","might",
    "can","this","that","these","those","it","its","new","use","using",
    "used","via","now","get","got","make","made","say","says","said","one",
    "two","also","just","more","than","over","about","into","other","which",
    "when","how","what","why","who","after","before",
}


def generate_label(keywords_lists: list[list[str]], titles: list[str], max_words: int = 3) -> str:
    counter: Counter = Counter()
    for kw_list in keywords_lists:
        for kw in (kw_list or []):
            clean = kw.lower().strip()
            if clean and clean not in STOPWORDS and len(clean) > 2:
                counter[clean] += 1
    top = [kw for kw, _ in counter.most_common(max_words)]
    if top:
        return " ".join(top)
    # Fallback: most common title words
    word_counter: Counter = Counter()
    for title in (titles or []):
        for word in title.lower().split():
            clean = word.strip(".,!?\"'()[]")
            if clean and clean not in STOPWORDS and len(clean) > 3:
                word_counter[clean] += 1
    top_words = [w for w, _ in word_counter.most_common(max_words)]
    return " ".join(top_words) if top_words else "unknown topic"


def categorize_cluster(keywords: list[str], sources: list[str]) -> str:
    kw_str  = " ".join(keywords).lower()
    src_str = " ".join(sources).lower()
    rules = [
        (["ai","llm","gpt","model","neural","machine learning","transformer","agent"], "AI & ML"),
        (["startup","funding","vc","seed","series","valuation","acquisition","ipo"],   "Startups & Funding"),
        (["crypto","bitcoin","ethereum","nft","defi","blockchain","web3"],             "Crypto & Web3"),
        (["tiktok","instagram","reels","shorts","viral","creator","influencer"],       "Creator Economy"),
        (["react","python","javascript","typescript","rust","golang","github"],        "Dev & Engineering"),
        (["climate","energy","solar","ev","electric","sustainability"],                "Climate & Energy"),
        (["health","medical","drug","fda","clinical","pharma","mental health"],        "Health & Medical"),
        (["politics","election","government","policy","regulation"],                   "Politics & Policy"),
        (["gaming","game","esports","playstation","xbox","nintendo"],                  "Gaming"),
    ]
    for triggers, category in rules:
        if any(t in kw_str for t in triggers):
            return category
    if "arxiv" in src_str:
        return "Research & Academia"
    return "General"
```

### Main Clusterer

`services/clusterer/clusterer.py`:

```python
"""
HDBSCAN Clusterer — Phase 2. Runs every 30 minutes.

Algorithm:
  1. Fetch embeddings from last 48h content_items
  2. Run HDBSCAN (metric=cosine, min_cluster_size=5)
  3. For each cluster: generate label, compute centroid, upsert trend_clusters
  4. Update cluster_id on content_items
  5. Write Redis signal so trend_engine rescores immediately

Noise items (label=-1) keep their existing cluster_id.
"""
import asyncio
import json
import os
import signal
from datetime import datetime, timedelta, timezone

import hdbscan
import numpy as np
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

from labeler import generate_label, categorize_cluster
from shared.logger import get_logger

log = get_logger("clusterer")

engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=5, pool_pre_ping=True)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

CLUSTER_INTERVAL_MINUTES = 30
WINDOW_HOURS  = 48
MIN_CLUSTER_SIZE = 5
MIN_SAMPLES   = 2


async def ensure_label_unique_constraint(session: AsyncSession):
    """Add UNIQUE(label) to trend_clusters if not already present."""
    try:
        await session.execute(text(
            "ALTER TABLE trend_clusters ADD CONSTRAINT trend_clusters_label_key UNIQUE (label)"
        ))
        await session.commit()
    except Exception:
        await session.rollback()


async def run_clustering_cycle():
    now          = datetime.now(timezone.utc)
    window_start = now - timedelta(hours=WINDOW_HOURS)

    log.info("Clustering cycle starting...")

    async with AsyncSessionLocal() as session:
        # ── Fetch embedded items ──────────────────────────────────────────
        rows = await session.execute(text("""
            SELECT id::text, embedding::text, keywords, title, source, engagement_normalized
            FROM content_items
            WHERE embedding IS NOT NULL
              AND created_at >= :window_start
            ORDER BY created_at DESC
            LIMIT 10000
        """), {"window_start": window_start})
        items = rows.fetchall()

        if len(items) < MIN_CLUSTER_SIZE * 2:
            log.info(f"Not enough embedded items ({len(items)}) to cluster — waiting")
            return

        log.info(f"Clustering {len(items)} embedded items")

        # ── Build embedding matrix ────────────────────────────────────────
        item_ids     = []
        embeddings   = []
        keywords_map = {}
        titles_map   = {}
        sources_map  = {}

        for row in items:
            item_id, emb_str, kws, title, source, _ = row
            try:
                vec = np.array(json.loads(emb_str), dtype=np.float32)
                if vec.shape[0] != 384:
                    continue
                item_ids.append(item_id)
                embeddings.append(vec)
                keywords_map[item_id] = kws or []
                titles_map[item_id]   = title or ""
                sources_map[item_id]  = source or ""
            except Exception as e:
                log.error(f"Embedding parse failed for {item_id}: {e}")

        if len(embeddings) < MIN_CLUSTER_SIZE * 2:
            log.info("Not enough valid embeddings")
            return

        X = np.array(embeddings)

        # ── HDBSCAN ──────────────────────────────────────────────────────
        clusterer = hdbscan.HDBSCAN(
            min_cluster_size=MIN_CLUSTER_SIZE,
            min_samples=MIN_SAMPLES,
            metric="cosine",
            cluster_selection_method="eom",
            prediction_data=True,
        )
        labels = clusterer.fit_predict(X)

        unique_clusters = set(labels) - {-1}
        log.info(f"Found {len(unique_clusters)} clusters, {np.sum(labels==-1)} noise points")

        # ── Process each cluster ─────────────────────────────────────────
        cluster_label_to_db_id: dict[int, int] = {}

        for cluster_label in unique_clusters:
            mask        = labels == cluster_label
            member_ids  = [item_ids[i] for i, m in enumerate(mask) if m]
            member_vecs = X[mask]

            centroid = member_vecs.mean(axis=0)
            norm = np.linalg.norm(centroid)
            if norm > 0:
                centroid = centroid / norm

            member_kws    = [keywords_map[mid] for mid in member_ids]
            member_titles = [titles_map[mid]   for mid in member_ids]
            member_srcs   = list(set(sources_map[mid] for mid in member_ids))

            label    = generate_label(member_kws, member_titles)
            category = categorize_cluster(
                [kw for kws in member_kws for kw in kws], member_srcs
            )
            top_kws  = list({kw for kws in member_kws for kw in kws})[:10]
            centroid_str = "[" + ",".join(f"{v:.6f}" for v in centroid.tolist()) + "]"

            result = await session.execute(text("""
                INSERT INTO trend_clusters
                    (label, category, item_count, source_list, centroid, top_keywords, last_seen_at, is_active)
                VALUES
                    (:label, :cat, :cnt, :srcs, :centroid::vector, :kws, NOW(), TRUE)
                ON CONFLICT (label) DO UPDATE SET
                    item_count   = EXCLUDED.item_count,
                    source_list  = EXCLUDED.source_list,
                    centroid     = EXCLUDED.centroid,
                    top_keywords = EXCLUDED.top_keywords,
                    last_seen_at = NOW(),
                    is_active    = TRUE
                RETURNING id
            """), {
                "label": label, "cat": category, "cnt": len(member_ids),
                "srcs": member_srcs, "centroid": centroid_str, "kws": top_kws,
            })
            db_id = result.scalar()
            cluster_label_to_db_id[cluster_label] = db_id

        await session.commit()

        # ── Mark old clusters inactive ───────────────────────────────────
        if cluster_label_to_db_id:
            active_ids = tuple(cluster_label_to_db_id.values())
            await session.execute(text("""
                UPDATE trend_clusters SET is_active = FALSE
                WHERE id NOT IN :ids AND last_seen_at < NOW() - INTERVAL '2 hours'
            """), {"ids": active_ids})
            await session.commit()

        # ── Update cluster_id on content_items ───────────────────────────
        updated = 0
        for i, item_id in enumerate(item_ids):
            label_idx = labels[i]
            if label_idx == -1:
                continue
            db_id = cluster_label_to_db_id.get(label_idx)
            if not db_id:
                continue
            await session.execute(text("""
                UPDATE content_items SET cluster_id = :cid WHERE id = :iid::uuid
            """), {"cid": db_id, "iid": item_id})
            updated += 1

        await session.commit()
        log.info(f"Assigned cluster_id to {updated} items")

        # ── Signal trend engine ──────────────────────────────────────────
        try:
            import redis as redis_sync
            r = redis_sync.from_url(os.environ["REDIS_URL"], decode_responses=True)
            r.set("cluster_updated", datetime.now(timezone.utc).isoformat(), ex=3600)
        except Exception as e:
            log.error(f"Redis signal failed: {e}")

    log.info("Clustering cycle complete")


async def main():
    log.info(f"Clusterer starting — every {CLUSTER_INTERVAL_MINUTES} min")
    async with AsyncSessionLocal() as session:
        await ensure_label_unique_constraint(session)

    scheduler = AsyncIOScheduler(timezone="UTC")
    scheduler.add_job(
        run_clustering_cycle,
        IntervalTrigger(minutes=CLUSTER_INTERVAL_MINUTES),
        misfire_grace_time=120,
    )
    scheduler.start()
    await run_clustering_cycle()

    stop = asyncio.Event()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    scheduler.shutdown()
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
```

---

## W10: Upgraded Trend Scorer (Cluster-Aware)

**Replace** `services/trend_engine/scorer.py` entirely:

```python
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
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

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


async def score_clusters(session: AsyncSession) -> int:
    now           = datetime.now(timezone.utc)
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
        HAVING COUNT(*) >= 3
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


async def score_unclusterd_fallback(session: AsyncSession) -> int:
    """Phase 1 keyword grouping for items not yet assigned a cluster."""
    now           = datetime.now(timezone.utc)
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
            "cid": fake_cid, "ts": datetime.now(timezone.utc), "cnt": total,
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
    async with AsyncSessionLocal() as session:
        c = await score_clusters(session)
        u = await score_unclusterd_fallback(session)
    log.info(f"Scored: {c} cluster trends + {u} keyword fallback trends")


async def main():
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


if __name__ == "__main__":
    asyncio.run(main())
```

---

## W11: Social Spiders — Instagram & TikTok

Add to collector `requirements.txt`:
```
playwright==1.44.0
```

After install:
```bash
playwright install chromium && playwright install-deps chromium
```

### Instagram Spider

`services/collector/spiders/instagram_spider.py`:

```python
"""
Instagram Spider — Playwright headless Chromium
Collects: trending hashtag posts, Reels detection, audio mentions
Interval: every 60 minutes
Fragile by nature — Instagram changes DOM quarterly. Selectors here
target data-testid and aria-label attributes (more stable than class names).
"""
import asyncio
import re
from datetime import datetime, timezone

from playwright.async_api import async_playwright, TimeoutError as PlaywrightTimeout

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.instagram")

SEED_HASHTAGS = [
    "ai", "chatgpt", "machinelearning", "startup", "saas",
    "contentcreator", "socialmedia", "digitalmarketing",
    "trending", "viral", "reels", "fyp",
    "india", "bangalore", "mumbai",
]

BASE_URL    = "https://www.instagram.com"
HASHTAG_URL = f"{BASE_URL}/explore/tags/{{hashtag}}/"
VIEWPORT    = {"width": 1366, "height": 768}
USER_AGENT  = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0.0.0 Safari/537.36"
)
BROWSER_ARGS = [
    "--no-sandbox", "--disable-setuid-sandbox",
    "--disable-dev-shm-usage", "--disable-blink-features=AutomationControlled",
]


def extract_audio(caption: str) -> str:
    for p in [r"🎵\s*(.{3,60}?)(?:\n|$|#)", r"(?:audio|sound|song)[:\s]+([^\n#@]{3,60})"]:
        m = re.search(p, caption, re.I)
        if m:
            return m.group(1).strip()[:80]
    return ""


def extract_hashtags(caption: str) -> list[str]:
    return list(set(re.findall(r"#(\w{2,30})", caption.lower())))[:15]


def track_audio(redis_client, audio_name: str, platform: str, sample_url: str):
    try:
        redis_client.zincrby(f"audio:{platform}", 1, audio_name)
        redis_client.expire(f"audio:{platform}", 86400 * 7)
        redis_client.hset(f"audio_url:{platform}", audio_name, sample_url)
    except Exception as e:
        log.error(f"Audio track failed: {e}")


async def run_instagram_spider(redis_client) -> int:
    count = 0
    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=True, args=BROWSER_ARGS)
        context = await browser.new_context(
            viewport=VIEWPORT, user_agent=USER_AGENT,
            locale="en-US", timezone_id="America/New_York",
        )
        await context.add_init_script(
            "Object.defineProperty(navigator,'webdriver',{get:()=>undefined});"
        )
        page = await context.new_page()

        for hashtag in SEED_HASHTAGS:
            try:
                await page.goto(HASHTAG_URL.format(hashtag=hashtag),
                                wait_until="networkidle", timeout=20000)
                await asyncio.sleep(2)

                # Post count from meta description
                post_count = 0
                try:
                    meta = await page.get_attribute('meta[name="description"]', "content") or ""
                    m = re.search(r"([\d,.]+[KMk]?)\s+Posts", meta)
                    if m:
                        s = m.group(1).replace(",","")
                        post_count = int(float(s.replace("K","000").replace("k","000").replace("M","000000")))
                except Exception:
                    pass

                posts = await page.query_selector_all("article a[href*='/p/']")
                for post_el in posts[:6]:
                    try:
                        href = await post_el.get_attribute("href") or ""
                        post_id = href.split("/p/")[-1].rstrip("/")
                        if not post_id:
                            continue
                        img = await post_el.query_selector("img")
                        alt = (await img.get_attribute("alt") if img else "") or ""
                        reel_icon = await post_el.query_selector(
                            "[aria-label*='Reel'],[aria-label*='reel']"
                        )
                        content_type = "reel" if reel_icon else "post"
                        audio = extract_audio(alt)
                        hashtags = extract_hashtags(alt) + [hashtag]
                        post_url = f"{BASE_URL}{href}"

                        raw = {
                            "hashtag": hashtag, "post_id": post_id,
                            "url": post_url, "caption": alt[:300],
                            "audio": audio, "content_type": content_type,
                            "post_count": post_count,
                        }
                        event = RawEvent(
                            source="instagram", source_id=f"ig_{post_id}",
                            title=f"#{hashtag}: {alt[:80]}" if alt else f"#{hashtag} post",
                            url=post_url, body=alt[:300], content_type=content_type,
                            hashtags=hashtags,
                            engagement={"hashtag": hashtag, "post_count": post_count,
                                        "audio": audio, "platform": "instagram"},
                            published_at=datetime.now(timezone.utc), raw_json=raw,
                        )
                        archive_event("instagram", event.source_id, raw)
                        redis_client.xadd("raw_events", event.to_stream_dict())
                        count += 1
                        if audio:
                            track_audio(redis_client, audio, "instagram", post_url)
                    except PlaywrightTimeout:
                        log.error(f"IG: post timeout in #{hashtag}")
                    except Exception as e:
                        log.error(f"IG: post error in #{hashtag}: {e}")

                await asyncio.sleep(3)

            except Exception as e:
                log.error(f"IG spider failed for #{hashtag}: {e}")

        await context.close()
        await browser.close()

    log.info(f"Instagram: {count} posts collected")
    return count
```

### TikTok Spider

`services/collector/spiders/tiktok_spider.py`:

```python
"""
TikTok Spider — HTTP scraping of public tag pages
Extracts __NEXT_DATA__ JSON from page HTML — more stable than DOM selectors.
Interval: every 90 minutes.
"""
import asyncio
import json
import re
from datetime import datetime, timezone

import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.tiktok")

BASE = "https://www.tiktok.com"
TAG_URL = f"{BASE}/tag/{{hashtag}}"

TRENDING_HASHTAGS = [
    "ai","chatgpt","tech","coding","startup","entrepreneur","business",
    "fyp","viral","trending","india","bangalore","contentcreator",
    "digitalmarketing","socialmedia","learnontiktok","smallbusiness",
    "motivation","productivity",
]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
        "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1"
    ),
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.tiktok.com/",
}


def extract_next_data(html: str) -> dict:
    m = re.search(r'<script[^>]+id="__NEXT_DATA__"[^>]*>(.+?)</script>', html, re.DOTALL)
    if m:
        try:
            return json.loads(m.group(1))
        except Exception:
            pass
    return {}


def parse_hashtag_page(data: dict, hashtag: str) -> list[dict]:
    posts = []
    try:
        props = data.get("props", {}).get("pageProps", {})
        challenge = props.get("challengeInfo", {})
        stats = challenge.get("statsV2", challenge.get("stats", {}))
        video_count = int(stats.get("videoCount", 0))
        view_count  = int(stats.get("viewCount",  0))
        desc = challenge.get("challengeInfo", {}).get("challenge", {}).get("desc", "")

        for item in props.get("itemList", [])[:10]:
            music = item.get("music", {})
            sound = f"{music.get('authorName','')} - {music.get('title','')}".strip(" -")
            posts.append({
                "hashtag": hashtag, "video_id": item.get("id", ""),
                "desc": item.get("desc", "")[:200], "sound": sound,
                "play_count":  item.get("stats", {}).get("playCount", 0),
                "like_count":  item.get("stats", {}).get("diggCount",  0),
                "share_count": item.get("stats", {}).get("shareCount", 0),
                "video_count": video_count, "view_count": view_count,
            })

        if not posts and (video_count > 0 or view_count > 0):
            posts.append({
                "hashtag": hashtag, "video_id": f"challenge_{hashtag}",
                "desc": desc or f"#{hashtag} challenge", "sound": "",
                "play_count": view_count, "like_count": 0, "share_count": 0,
                "video_count": video_count, "view_count": view_count,
            })
    except Exception as e:
        log.error(f"TikTok parse failed for #{hashtag}: {e}")
    return posts


def track_audio(redis_client, audio_name: str, platform: str, sample_url: str):
    try:
        redis_client.zincrby(f"audio:{platform}", 1, audio_name)
        redis_client.expire(f"audio:{platform}", 86400 * 7)
        redis_client.hset(f"audio_url:{platform}", audio_name, sample_url)
    except Exception as e:
        log.error(f"Audio track failed: {e}")


async def run_tiktok_spider(redis_client) -> int:
    count = 0
    async with httpx.AsyncClient(headers=HEADERS, follow_redirects=True, timeout=20) as client:
        for hashtag in TRENDING_HASHTAGS:
            try:
                r = await client.get(TAG_URL.format(hashtag=hashtag))
                r.raise_for_status()
                posts = parse_hashtag_page(extract_next_data(r.text), hashtag)
                if not posts:
                    log.warning(f"TikTok: no posts for #{hashtag}")

                for post in posts:
                    sound = post.get("sound", "")
                    raw = {**post, "url": f"{BASE}/tag/{hashtag}"}
                    event = RawEvent(
                        source="tiktok",
                        source_id=f"tt_{hashtag}_{post['video_id']}",
                        title=post["desc"] or f"#{hashtag} on TikTok",
                        url=f"{BASE}/tag/{hashtag}", body=post["desc"],
                        content_type="short", hashtags=[hashtag],
                        engagement={
                            "play_count":  post.get("play_count",  0),
                            "like_count":  post.get("like_count",  0),
                            "share_count": post.get("share_count", 0),
                            "video_count": post.get("video_count", 0),
                            "platform":    "tiktok", "sound": sound,
                        },
                        published_at=datetime.now(timezone.utc), raw_json=raw,
                    )
                    archive_event("tiktok", event.source_id, raw)
                    redis_client.xadd("raw_events", event.to_stream_dict())
                    count += 1
                    if sound:
                        track_audio(redis_client, sound, "tiktok", f"{BASE}/tag/{hashtag}")

                await asyncio.sleep(4)

            except httpx.HTTPStatusError as e:
                log.error(f"TikTok HTTP {e.response.status_code} for #{hashtag}")
                if e.response.status_code == 429:
                    await asyncio.sleep(60)
            except Exception as e:
                log.error(f"TikTok spider failed for #{hashtag}: {e}")

    log.info(f"TikTok: {count} items collected")
    return count
```

---

## W12: Audio Tracker

`services/collector/spiders/audio_tracker.py`:

```python
"""
Audio Trend Tracker — aggregates Redis audio sorted sets into audio_trends table.
Runs every 6 hours.
"""
import asyncio
import os
from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

from shared.logger import get_logger

log = get_logger("collector.audio_tracker")

engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=3, pool_pre_ping=True)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

PLATFORMS = ["instagram", "tiktok", "youtube_shorts"]
TOP_N = 50


async def run_audio_tracker(redis_client) -> int:
    count = 0
    async with AsyncSessionLocal() as session:
        for platform in PLATFORMS:
            try:
                top_sounds = redis_client.zrevrange(f"audio:{platform}", 0, TOP_N - 1, withscores=True)
            except Exception as e:
                log.error(f"Audio Redis read failed for {platform}: {e}")
                continue

            for audio_name, use_count in top_sounds:
                if not audio_name or len(audio_name.strip()) < 3:
                    continue
                sample_url = ""
                try:
                    sample_url = redis_client.hget(f"audio_url:{platform}", audio_name) or ""
                except Exception:
                    pass

                # Growth rate from Redis history list
                growth_rate = 0.0
                history_key = f"audio_history:{platform}:{audio_name}"
                try:
                    prev = redis_client.lindex(history_key, -1)
                    prev_count = float(prev) if prev else 0
                    growth_rate = ((use_count - prev_count) / max(prev_count, 1)) * 100
                    redis_client.rpush(history_key, use_count)
                    redis_client.ltrim(history_key, -24, -1)
                    redis_client.expire(history_key, 86400 * 7)
                except Exception:
                    pass

                try:
                    await session.execute(text("""
                        INSERT INTO audio_trends
                            (audio_name, platform, use_count, growth_rate, last_seen_at, sample_urls)
                        VALUES
                            (:audio, :platform, :count, :growth, NOW(), ARRAY[:url])
                        ON CONFLICT (audio_name, platform) DO UPDATE SET
                            use_count    = EXCLUDED.use_count,
                            growth_rate  = EXCLUDED.growth_rate,
                            last_seen_at = NOW(),
                            sample_urls  = CASE
                                WHEN :url = ANY(audio_trends.sample_urls) THEN audio_trends.sample_urls
                                ELSE audio_trends.sample_urls || ARRAY[:url]::text[]
                            END
                    """), {
                        "audio": audio_name.strip()[:200], "platform": platform,
                        "count": int(use_count), "growth": round(growth_rate, 2),
                        "url": sample_url[:500] if sample_url else "",
                    })
                    count += 1
                except Exception as e:
                    log.error(f"Audio DB write failed: {e}")

        await session.commit()

    log.info(f"Audio tracker: {count} audio trends updated")
    return count
```

### Register New Spiders

Add to `services/collector/scheduler.py`:

```python
# Add imports at top:
from spiders.instagram_spider import run_instagram_spider
from spiders.tiktok_spider    import run_tiktok_spider
from spiders.audio_tracker    import run_audio_tracker

# Add inside main(), after existing scheduler.add_job() calls:
scheduler.add_job(run_spider, IntervalTrigger(minutes=60),  args=["instagram",     run_instagram_spider, redis_client])
scheduler.add_job(run_spider, IntervalTrigger(minutes=90),  args=["tiktok",        run_tiktok_spider,    redis_client])
scheduler.add_job(run_spider, IntervalTrigger(minutes=360), args=["audio_tracker", run_audio_tracker,    redis_client])

# Add inside the asyncio.gather() startup block:
# run_spider("instagram",     run_instagram_spider, redis_client),
# run_spider("tiktok",        run_tiktok_spider,    redis_client),
# run_spider("audio_tracker", run_audio_tracker,    redis_client),
```

---

## W13: Opportunity Engine

`services/opportunity_engine/requirements.txt`:

```
sqlalchemy[asyncio]==2.0.30
asyncpg==0.29.0
apscheduler==3.10.4
python-dotenv==1.0.1
sentry-sdk==2.3.1

-e ../../shared
```

`services/opportunity_engine/Dockerfile`:

```dockerfile
FROM python:3.11-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends gcc libpq-dev && rm -rf /var/lib/apt/lists/*
COPY ../../shared /shared
RUN pip install -e /shared
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
CMD ["python", "engine.py"]
```

`services/opportunity_engine/detectors.py`:

```python
"""
Three detectors — each returns a list of opportunity dicts.
  1. regional_gap        — trending in region A, absent in region B
  2. velocity_spike      — trend moving at 5× average rate
  3. cross_platform_early — on YouTube Shorts, not yet on IG/TikTok
"""
from datetime import datetime, timedelta, timezone
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

REGION_PAIRS = [("US","IN"),("US","GB"),("GB","IN"),("US","AU"),("US","DE"),("US","BR")]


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
            opportunities.append({
                "cluster_id": cid, "opportunity_type": "regional_gap",
                "title": f"'{label}' trending in {src_r}, absent in {tgt_r}",
                "description": (
                    f"Topic '{label}' has {src_cnt} items in {src_r} (score {score:.0f}) "
                    f"but only {tgt_cnt} in {tgt_r}. First-mover window in {tgt_r}. "
                    f"Category: {cat}."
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
            "title": f"'{r[1]}' is spiking ({r[4]:.1f}× average rate)",
            "description": (
                f"'{r[1]}' growing at {r[4]:.1f}× normal. Momentum: {r[5]:+.2f}. "
                f"Active on: {', '.join(r[6] or [])}. High urgency."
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
            "title": f"'{r[1]}' on YouTube, not yet on IG/TikTok",
            "description": (
                f"'{r[1]}' trending on YouTube (score {r[3]:.0f}) but not on Instagram/TikTok. "
                f"Historical lag: 24–72h. Create now for first-mover advantage."
            ),
            "competition_level": "low", "urgency_hours": 24,
            "target_region": "", "score": round(float(r[3]), 2),
        }
        for r in rows.fetchall()
    ]
```

`services/opportunity_engine/engine.py`:

```python
"""Opportunity Engine — runs all detectors every 60 min, deduplicates, writes to DB."""
import asyncio
import os
import signal

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

from detectors import detect_regional_gaps, detect_velocity_spikes, detect_cross_platform_early
from shared.logger import get_logger

log = get_logger("opportunity_engine")
engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=5, pool_pre_ping=True)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


async def run_opportunity_cycle():
    log.info("Opportunity cycle starting...")
    async with AsyncSessionLocal() as session:
        all_opps = []
        for detector in [detect_regional_gaps, detect_velocity_spikes, detect_cross_platform_early]:
            try:
                all_opps.extend(await detector(session))
            except Exception as e:
                log.error(f"{detector.__name__} failed: {e}")

        inserted = 0
        for opp in all_opps:
            try:
                dup = await session.execute(text("""
                    SELECT id FROM opportunities
                    WHERE cluster_id=:cid AND opportunity_type=:ot
                      AND created_at > NOW() - INTERVAL '6 hours'
                    LIMIT 1
                """), {"cid": opp["cluster_id"], "ot": opp["opportunity_type"]})
                if dup.fetchone():
                    continue
                await session.execute(text("""
                    INSERT INTO opportunities
                        (cluster_id,opportunity_type,title,description,
                         competition_level,urgency_hours,target_region,score)
                    VALUES
                        (:cluster_id,:opportunity_type,:title,:description,
                         :competition_level,:urgency_hours,:target_region,:score)
                """), opp)
                inserted += 1
            except Exception as e:
                log.error(f"Opp insert failed: {e}")
        await session.commit()
        log.info(f"Opportunities: {inserted} new")


async def main():
    scheduler = AsyncIOScheduler(timezone="UTC")
    scheduler.add_job(run_opportunity_cycle, IntervalTrigger(minutes=60))
    scheduler.start()
    await run_opportunity_cycle()
    stop = asyncio.Event()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    scheduler.shutdown()
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
```

---

## W14: Alert Service

`services/alert_service/requirements.txt`:

```
sqlalchemy[asyncio]==2.0.30
asyncpg==0.29.0
apscheduler==3.10.4
httpx==0.27.0
python-dotenv==1.0.1
sentry-sdk==2.3.1

-e ../../shared
```

Add to `.env.example`:
```bash
RESEND_API_KEY=re_xxxx
ALERT_FROM_EMAIL=alerts@yourdomain.com
```

`services/alert_service/templates.py`:

```python
def spike_alert_html(label: str, score: float, velocity: float,
                     sources: list[str], opp_title: str = "") -> str:
    src_str = ", ".join(sources) if sources else "multiple platforms"
    opp_row = f"<tr><td style='padding:10px 0;border-top:1px solid #eee'><b>💡 Opportunity:</b> {opp_title}</td></tr>" if opp_title else ""
    return f"""<!DOCTYPE html><html><body style="font-family:Arial,sans-serif;max-width:600px;margin:0 auto;padding:20px;color:#1a1a1a">
<h2 style="color:#e25822">🔥 Trend Alert: {label}</h2>
<table width="100%">
  <tr><td style="padding:8px 0"><b>Score:</b> {score:.0f}/100</td></tr>
  <tr><td style="padding:8px 0"><b>Velocity:</b> {velocity:.1f}× average</td></tr>
  <tr><td style="padding:8px 0"><b>Platforms:</b> {src_str}</td></tr>
  {opp_row}
</table>
<p style="color:#666;font-size:13px;margin-top:24px">You set up an alert for "{label}" in CreatorX.</p>
</body></html>"""


def spike_alert_text(label: str, score: float, velocity: float,
                     sources: list[str], opp_title: str = "") -> str:
    return f"TREND ALERT: {label}\nScore: {score:.0f}/100\nVelocity: {velocity:.1f}×\nPlatforms: {', '.join(sources)}\n{'Opportunity: '+opp_title if opp_title else ''}".strip()
```

`services/alert_service/alerter.py`:

```python
"""Alert Service — checks every 15 min, sends emails via Resend, deduplicates."""
import asyncio
import os
import signal

import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

from templates import spike_alert_html, spike_alert_text
from shared.logger import get_logger

log = get_logger("alert_service")
engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=5, pool_pre_ping=True)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

RESEND_API = "https://api.resend.com/emails"
FROM_EMAIL = os.getenv("ALERT_FROM_EMAIL", "alerts@creatorx.io")
RESEND_KEY = os.getenv("RESEND_API_KEY", "")


async def send_email(to: str, subject: str, html: str, text: str) -> bool:
    if not RESEND_KEY:
        log.warning("RESEND_API_KEY not set")
        return False
    async with httpx.AsyncClient() as client:
        try:
            r = await client.post(
                RESEND_API,
                headers={"Authorization": f"Bearer {RESEND_KEY}", "Content-Type": "application/json"},
                json={"from": FROM_EMAIL, "to": [to], "subject": subject, "html": html, "text": text},
                timeout=10,
            )
            return r.status_code == 200
        except Exception as e:
            log.error(f"Email send failed: {e}")
            return False


async def run_alert_cycle():
    async with AsyncSessionLocal() as session:
        alerts = (await session.execute(text("""
            SELECT ua.id, ua.user_id, u.email, ua.keyword, ua.min_score
            FROM user_alerts ua JOIN users u ON u.id=ua.user_id
            WHERE ua.is_active=TRUE AND u.email IS NOT NULL
        """))).fetchall()

        for alert_row in alerts:
            _, user_id, email, keyword, min_score = alert_row

            trend = (await session.execute(text("""
                SELECT cluster_id, label, trend_score, velocity, status, sources
                FROM trend_scores
                WHERE label ILIKE :kw AND trend_score >= :ms
                  AND scored_at >= NOW() - INTERVAL '30 minutes'
                ORDER BY trend_score DESC LIMIT 1
            """), {"kw": f"%{keyword}%", "ms": min_score})).fetchone()
            if not trend:
                continue

            cluster_id, label, score, velocity, status, sources = trend

            dup = (await session.execute(text("""
                SELECT id FROM sent_alerts
                WHERE user_id=:uid AND cluster_id=:cid AND alert_type='spike'
                  AND sent_at > NOW() - INTERVAL '6 hours'
                LIMIT 1
            """), {"uid": str(user_id), "cid": cluster_id})).fetchone()
            if dup:
                continue

            opp = (await session.execute(text("""
                SELECT title FROM opportunities
                WHERE cluster_id=:cid AND created_at > NOW() - INTERVAL '2 hours'
                ORDER BY score DESC LIMIT 1
            """), {"cid": cluster_id})).fetchone()
            opp_title = opp[0] if opp else ""

            subject = f"🔥 '{label}' is {status} (score {score:.0f})"
            sent = await send_email(
                email, subject,
                spike_alert_html(label, score, velocity, sources or [], opp_title),
                spike_alert_text(label, score, velocity, sources or [], opp_title),
            )
            if sent:
                await session.execute(text(
                    "INSERT INTO sent_alerts (user_id,cluster_id,alert_type) VALUES (:uid,:cid,'spike')"
                ), {"uid": str(user_id), "cid": cluster_id})
                await session.commit()


async def main():
    scheduler = AsyncIOScheduler(timezone="UTC")
    scheduler.add_job(run_alert_cycle, IntervalTrigger(minutes=15))
    scheduler.start()
    await run_alert_cycle()
    stop = asyncio.Event()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    scheduler.shutdown()
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
```

`services/alert_service/Dockerfile`:

```dockerfile
FROM python:3.11-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends gcc libpq-dev && rm -rf /var/lib/apt/lists/*
COPY ../../shared /shared
RUN pip install -e /shared
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
CMD ["python", "alerter.py"]
```

---

## W15: JWT Auth on the API

Add to `services/api/requirements.txt`:
```
bcrypt==4.1.3
```

Add to `.env.example`:
```bash
JWT_SECRET=your-32-char-minimum-secret-key-here
```

`services/api/middleware/__init__.py` — empty file.

`services/api/middleware/auth.py`:

```python
"""
Auth middleware. Supports:
  Authorization: Bearer <jwt>   — web dashboard
  X-API-Key: <key>              — programmatic access

Tiers: free (leaderboard + search only) | pro (all) | team (all, higher rate limit)
"""
import hashlib
import hmac
import os
import time
import base64
import json
from datetime import datetime, timezone
from typing import Optional

from fastapi import Request, HTTPException

from shared.logger import get_logger

log = get_logger("api.auth")
JWT_SECRET = os.getenv("JWT_SECRET", "change-me-in-prod-min32chars!!!!")

FREE_ALLOWED = {
    "/", "/ping", "/docs", "/redoc", "/openapi.json",
    "/api/v1/health", "/api/v1/stats", "/api/v1/sources",
    "/api/v1/trends/leaderboard", "/api/v1/trends/search",
    "/api/v1/auth/login", "/api/v1/auth/register",
}
OPEN_ROUTES = {"/", "/ping", "/docs", "/redoc", "/openapi.json",
               "/api/v1/auth/login", "/api/v1/auth/register"}


class AuthUser:
    def __init__(self, user_id: str, email: str, tier: str):
        self.user_id = user_id
        self.email   = email
        self.tier    = tier


def _sign(msg: bytes) -> bytes:
    return hmac.new(JWT_SECRET.encode(), msg, hashlib.sha256).digest()


def create_jwt(user_id: str, email: str, tier: str, exp_hours: int = 168) -> str:
    header  = base64.urlsafe_b64encode(json.dumps({"alg":"HS256","typ":"JWT"}).encode()).rstrip(b"=").decode()
    payload = base64.urlsafe_b64encode(json.dumps({
        "sub": user_id, "email": email, "tier": tier,
        "exp": int(time.time()) + exp_hours * 3600,
    }).encode()).rstrip(b"=").decode()
    sig = base64.urlsafe_b64encode(_sign(f"{header}.{payload}".encode())).rstrip(b"=").decode()
    return f"{header}.{payload}.{sig}"


def decode_jwt(token: str) -> dict | None:
    try:
        h, p, s = token.split(".")
        expected = base64.urlsafe_b64encode(_sign(f"{h}.{p}".encode())).rstrip(b"=").decode()
        if not hmac.compare_digest(expected, s):
            return None
        payload = json.loads(base64.urlsafe_b64decode(p + "=="))
        if payload.get("exp", 0) < time.time():
            return None
        return payload
    except Exception:
        return None


async def get_current_user(request: Request) -> Optional[AuthUser]:
    path = request.url.path
    if path in OPEN_ROUTES:
        return None

    auth = request.headers.get("Authorization", "")
    if auth.startswith("Bearer "):
        payload = decode_jwt(auth[7:])
        if not payload:
            raise HTTPException(status_code=401, detail="Invalid or expired token")
        return AuthUser(payload["sub"], payload.get("email",""), payload.get("tier","free"))

    api_key = request.headers.get("X-API-Key", "")
    if api_key:
        from database import AsyncSessionLocal
        from sqlalchemy import text
        async with AsyncSessionLocal() as session:
            row = (await session.execute(text(
                "SELECT id::text,email,tier FROM users WHERE api_key=:k AND tier!='banned'"
            ), {"k": api_key})).fetchone()
            if not row:
                raise HTTPException(status_code=401, detail="Invalid API key")
            await session.execute(text("UPDATE users SET last_active=NOW() WHERE api_key=:k"), {"k": api_key})
            await session.commit()
            return AuthUser(row[0], row[1], row[2])

    raise HTTPException(status_code=401, detail="Authentication required")


def check_route_access(user: AuthUser, path: str):
    if user.tier in ("pro", "team", "admin"):
        return
    if not any(path.startswith(r) for r in FREE_ALLOWED):
        raise HTTPException(status_code=403, detail="Upgrade to Pro to access this endpoint")
```

`services/api/routers/auth.py`:

```python
"""Register, login, get current user."""
import bcrypt
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, EmailStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_session
from middleware.auth import create_jwt, AuthUser, get_current_user

router = APIRouter(prefix="/api/v1/auth", tags=["auth"])


class RegisterReq(BaseModel):
    email: EmailStr
    password: str
    name: str = ""


class LoginReq(BaseModel):
    email: EmailStr
    password: str


@router.post("/register")
async def register(req: RegisterReq, session: AsyncSession = Depends(get_session)):
    exists = (await session.execute(
        text("SELECT id FROM users WHERE email=:e"), {"e": req.email}
    )).fetchone()
    if exists:
        raise HTTPException(409, "Email already registered")

    pw_hash = bcrypt.hashpw(req.password.encode(), bcrypt.gensalt()).decode()
    row = (await session.execute(text("""
        INSERT INTO users (email, password_hash, name, tier)
        VALUES (:e, :pw, :name, 'pro')
        RETURNING id::text, api_key
    """), {"e": req.email, "pw": pw_hash, "name": req.name})).fetchone()
    await session.commit()

    user_id, api_key = row
    return {
        "user_id": user_id, "email": req.email, "tier": "pro",
        "token":   create_jwt(user_id, req.email, "pro"),
        "api_key": api_key,
    }


@router.post("/login")
async def login(req: LoginReq, session: AsyncSession = Depends(get_session)):
    row = (await session.execute(text(
        "SELECT id::text,password_hash,tier,api_key FROM users WHERE email=:e"
    ), {"e": req.email})).fetchone()
    if not row or not bcrypt.checkpw(req.password.encode(), row[1].encode()):
        raise HTTPException(401, "Invalid credentials")
    await session.execute(text("UPDATE users SET last_active=NOW() WHERE id=:uid::uuid"), {"uid": row[0]})
    await session.commit()
    return {
        "user_id": row[0], "tier": row[2], "api_key": row[3],
        "token":   create_jwt(row[0], req.email, row[2]),
    }


@router.get("/me")
async def get_me(user: AuthUser = Depends(get_current_user)):
    if not user:
        raise HTTPException(401, "Not authenticated")
    return {"user_id": user.user_id, "email": user.email, "tier": user.tier}
```

`services/api/routers/opportunities.py`:

```python
"""Opportunities + audio trending endpoints."""
from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from cache import cache_get, cache_set
from database import get_session

router = APIRouter(prefix="/api/v1", tags=["opportunities"])


@router.get("/opportunities")
async def list_opportunities(
    opp_type: str | None = Query(None),
    region: str | None = Query(None),
    min_score: float = Query(0.0),
    limit: int = Query(30, le=100),
    session: AsyncSession = Depends(get_session),
):
    """
    Active opportunities sorted by urgency.
    Response: { "opportunities": [{id, cluster_id, opportunity_type, title,
                description, competition_level, urgency_hours, target_region,
                score, created_at, trend_label, trend_score}] }
    """
    cache_key = f"opps:{opp_type}:{region}:{min_score}:{limit}"
    if cached := cache_get(cache_key):
        return cached

    filters = ["o.score >= :ms", "o.created_at > NOW() - INTERVAL '24 hours'"]
    params: dict = {"ms": min_score, "limit": limit}
    if opp_type:
        filters.append("o.opportunity_type = :ot")
        params["ot"] = opp_type
    if region:
        filters.append("o.target_region = :r")
        params["r"] = region

    rows = await session.execute(text(f"""
        SELECT o.id::text, o.cluster_id, o.opportunity_type, o.title,
               o.description, o.competition_level, o.urgency_hours,
               o.target_region, o.score, o.created_at,
               tc.label, ts.trend_score
        FROM opportunities o
        LEFT JOIN trend_clusters tc ON tc.id = o.cluster_id
        LEFT JOIN LATERAL (
            SELECT trend_score FROM trend_scores
            WHERE cluster_id=o.cluster_id ORDER BY scored_at DESC LIMIT 1
        ) ts ON TRUE
        WHERE {" AND ".join(filters)}
        ORDER BY o.urgency_hours ASC, o.score DESC
        LIMIT :limit
    """), params)

    result = {"opportunities": [
        {"id": r[0], "cluster_id": r[1], "opportunity_type": r[2],
         "title": r[3], "description": r[4], "competition_level": r[5],
         "urgency_hours": r[6], "target_region": r[7],
         "score": round(float(r[8] or 0), 1),
         "created_at": r[9].isoformat() if r[9] else None,
         "trend_label": r[10],
         "trend_score": round(float(r[11] or 0), 1) if r[11] else None}
        for r in rows.fetchall()
    ]}
    cache_set(cache_key, result, ttl=300)
    return result


@router.get("/audio/trending")
async def get_trending_audio(
    platform: str | None = Query(None),
    limit: int = Query(20, le=50),
    session: AsyncSession = Depends(get_session),
):
    """
    Trending audio across platforms.
    Response: { "audio": [{audio_name, platform, use_count, growth_rate,
                            last_seen_at, sample_urls}] }
    """
    cache_key = f"audio:trending:{platform}:{limit}"
    if cached := cache_get(cache_key):
        return cached

    filters = ["last_seen_at > NOW() - INTERVAL '48 hours'"]
    params: dict = {"limit": limit}
    if platform:
        filters.append("platform = :p")
        params["p"] = platform

    rows = await session.execute(text(f"""
        SELECT audio_name, platform, use_count, growth_rate, last_seen_at, sample_urls
        FROM audio_trends
        WHERE {" AND ".join(filters)}
        ORDER BY growth_rate DESC, use_count DESC
        LIMIT :limit
    """), params)

    result = {"audio": [
        {"audio_name": r[0], "platform": r[1], "use_count": r[2],
         "growth_rate": round(float(r[3] or 0), 1),
         "last_seen_at": r[4].isoformat() if r[4] else None,
         "sample_urls": (r[5] or [])[:3]}
        for r in rows.fetchall()
    ]}
    cache_set(cache_key, result, ttl=300)
    return result


@router.get("/trends/{trend_id}/opportunities")
async def get_trend_opportunities(trend_id: int, session: AsyncSession = Depends(get_session)):
    """Opportunities linked to a specific trend cluster."""
    rows = await session.execute(text("""
        SELECT id::text, opportunity_type, title, description,
               competition_level, urgency_hours, target_region, score, created_at
        FROM opportunities
        WHERE cluster_id=:cid AND created_at > NOW() - INTERVAL '24 hours'
        ORDER BY urgency_hours ASC, score DESC
    """), {"cid": trend_id})
    return {"cluster_id": trend_id, "opportunities": [
        {"id": r[0], "opportunity_type": r[1], "title": r[2], "description": r[3],
         "competition_level": r[4], "urgency_hours": r[5], "target_region": r[6],
         "score": round(float(r[7] or 0), 1), "created_at": r[8].isoformat() if r[8] else None}
        for r in rows.fetchall()
    ]}
```

### Updated main.py

**Replace** `services/api/main.py` with:

```python
"""Content Trend Radar API — Phase 2. Adds auth middleware + new routers."""
import os
import sentry_sdk
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address

from routers import trends, health, content, opportunities, auth
from middleware.auth import get_current_user, check_route_access, OPEN_ROUTES
from shared.logger import get_logger

log = get_logger("api.main")

if dsn := os.getenv("SENTRY_DSN"):
    sentry_sdk.init(dsn=dsn, traces_sample_rate=0.1)

limiter = Limiter(key_func=get_remote_address)

app = FastAPI(
    title="Content Trend Radar API",
    version="2.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)


@app.middleware("http")
async def auth_middleware(request: Request, call_next):
    path = request.url.path
    if path in OPEN_ROUTES or path.startswith("/docs") or path.startswith("/redoc"):
        return await call_next(request)
    try:
        user = await get_current_user(request)
        if user:
            check_route_access(user, path)
            request.state.user = user
    except Exception as e:
        return JSONResponse(
            status_code=getattr(e, "status_code", 401),
            content={"error": getattr(e, "detail", str(e))},
        )
    return await call_next(request)


app.include_router(auth.router)
app.include_router(trends.router)
app.include_router(health.router)
app.include_router(content.router)
app.include_router(opportunities.router)


@app.get("/")
async def root():
    return {"service": "Content Trend Radar API", "version": "2.0.0", "docs": "/docs"}


@app.get("/ping")
async def ping():
    return {"status": "ok"}


@app.exception_handler(Exception)
async def global_exc(request: Request, exc: Exception):
    log.error(f"Unhandled: {exc} — {request.url}")
    return JSONResponse(status_code=500, content={"error": str(exc)})
```

---

## W16: Processor Upgrades

### Real Language Detection

In `services/processor/extractor.py`, **replace** `detect_language_simple`:

```python
# Add to requirements.txt: langdetect==1.0.9

from langdetect import detect as _ld_detect, DetectorFactory, LangDetectException
DetectorFactory.seed = 42   # deterministic output

def detect_language_real(text: str) -> str:
    if not text or len(text.strip()) < 20:
        return "en"
    try:
        return _ld_detect(text[:300]) or "en"
    except LangDetectException:
        return "en"
    except Exception:
        return "en"
```

In `services/processor/consumer.py`, change one line:
```python
# Old:
language = detect_language_simple(text_for_nlp) or event.language or "en"
# New:
language = detect_language_real(text_for_nlp) or event.language or "en"
```

Also in `consumer.py`, add after the `write_content_item` call:
```python
# Flag new items for embedding
if item_id:
    async with AsyncSessionLocal() as flag_session:
        await flag_session.execute(text("""
            UPDATE content_items SET needs_embedding=TRUE
            WHERE id=:id::uuid AND embedding IS NULL
        """), {"id": item_id})
        await flag_session.commit()
```

---

## Dashboard Wiring — Phase 2 New Endpoints

All Phase 1 endpoints remain identical. Add these:

```javascript
// Updated apiFetch — include Bearer token if logged in
async function apiFetch(path, options = {}) {
  const token = localStorage.getItem("token");
  const headers = {
    "Accept": "application/json",
    ...(token ? {"Authorization": `Bearer ${token}`} : {}),
    ...options.headers,
  };
  try {
    const res = await fetch(`${API_BASE}${path}`, {...options, headers});
    if (res.status === 401) {
      localStorage.removeItem("token");
      window.location.href = "/login.html";
      return null;
    }
    if (!res.ok) {
      const err = await res.json().catch(() => ({detail: res.statusText}));
      throw new Error(err.detail || `HTTP ${res.status}`);
    }
    return res.json();
  } catch (e) {
    console.error(`API error for ${path}:`, e.message);
    return null;
  }
}

// ── Auth ──────────────────────────────────────────────────────────────────
async function login(email, password) {
  const res = await fetch(`${API_BASE}/api/v1/auth/login`, {
    method: "POST",
    headers: {"Content-Type": "application/json"},
    body: JSON.stringify({email, password}),
  });
  const data = await res.json();
  if (!res.ok) throw new Error(data.detail);
  localStorage.setItem("token", data.token);
  localStorage.setItem("api_key", data.api_key);
  return data;
}

async function register(email, password, name = "") {
  const res = await fetch(`${API_BASE}/api/v1/auth/register`, {
    method: "POST",
    headers: {"Content-Type": "application/json"},
    body: JSON.stringify({email, password, name}),
  });
  const data = await res.json();
  if (!res.ok) throw new Error(data.detail);
  localStorage.setItem("token", data.token);
  return data;
}

// ── Opportunities ─────────────────────────────────────────────────────────
async function fetchOpportunities({type=null, region=null, limit=20}={}) {
  const p = new URLSearchParams({limit});
  if (type)   p.append("opp_type", type);
  if (region) p.append("region",   region);
  return apiFetch(`/api/v1/opportunities?${p}`);
}
// res.opportunities = [{id, opportunity_type, title, description,
//                       competition_level, urgency_hours, target_region,
//                       score, trend_label, trend_score, created_at}]

const OPP_TYPE_LABELS = {
  regional_gap:         "🌍 Regional Gap",
  velocity_spike:       "⚡ Spike",
  cross_platform_early: "🎯 First Mover",
};
const COMP_COLORS = {low:"green", medium:"orange", high:"red"};

// ── Audio Trends ──────────────────────────────────────────────────────────
async function fetchTrendingAudio(platform=null, limit=20) {
  const p = new URLSearchParams({limit});
  if (platform) p.append("platform", platform);
  return apiFetch(`/api/v1/audio/trending?${p}`);
}
// res.audio = [{audio_name, platform, use_count, growth_rate, sample_urls}]

// ── Trend Opportunities (from detail view) ────────────────────────────────
async function fetchTrendOpportunities(trendId) {
  return apiFetch(`/api/v1/trends/${trendId}/opportunities`);
}
```

---

## Phase 2 End-to-End Tests

### Test 1: Embeddings

```bash
psql $DATABASE_URL -c "
SELECT
  COUNT(*) FILTER (WHERE embedding IS NOT NULL) AS embedded,
  COUNT(*) FILTER (WHERE embedding IS NULL)     AS pending,
  COUNT(*) TOTAL
FROM content_items;"
# After 1h: embedded should be growing, pending < 500

psql $DATABASE_URL -c "
SELECT embedding_model, COUNT(*) FROM content_items
WHERE embedding IS NOT NULL GROUP BY embedding_model;"
# Expected: all-MiniLM-L6-v2 for English, multilingual model for others
```

### Test 2: Clustering

```bash
psql $DATABASE_URL -c "
SELECT id, label, category, item_count, is_active
FROM trend_clusters ORDER BY item_count DESC LIMIT 15;"
# Expected: 10+ rows with recognizable labels after 30 min

psql $DATABASE_URL -c "
SELECT COUNT(*) FROM content_items WHERE cluster_id IS NOT NULL;"
# Should be majority of embedded items
```

### Test 3: Scoring (Phase 2)

```bash
psql $DATABASE_URL -c "
SELECT ts.label, ts.trend_score, ts.status, ts.velocity, ts.sources
FROM trend_scores ts
WHERE ts.scored_at >= NOW() - INTERVAL '30 minutes'
ORDER BY ts.trend_score DESC LIMIT 15;"
# cluster_id should now be positive integers (real clusters), not just negative (keyword fallback)
```

### Test 4: Opportunities

```bash
psql $DATABASE_URL -c "
SELECT opportunity_type, COUNT(*), ROUND(AVG(score)::numeric,1) AS avg_score
FROM opportunities WHERE created_at > NOW() - INTERVAL '24 hours'
GROUP BY opportunity_type;"

curl -s -H "Authorization: Bearer $TOKEN" \
  "$BASE/api/v1/opportunities?limit=3" | python3 -m json.tool
```

### Test 5: Audio

```bash
redis-cli -u $REDIS_URL ZREVRANGE audio:instagram 0 9 WITHSCORES
redis-cli -u $REDIS_URL ZREVRANGE audio:tiktok    0 9 WITHSCORES

psql $DATABASE_URL -c "
SELECT audio_name, platform, use_count, growth_rate
FROM audio_trends ORDER BY growth_rate DESC LIMIT 10;"

curl -s -H "Authorization: Bearer $TOKEN" \
  "$BASE/api/v1/audio/trending" | python3 -m json.tool
```

### Test 6: Auth

```bash
# Register
curl -s -X POST "$BASE/api/v1/auth/register" \
  -H "Content-Type: application/json" \
  -d '{"email":"test@example.com","password":"testpass123"}' | python3 -m json.tool

# Get token
TOKEN=$(curl -s -X POST "$BASE/api/v1/auth/login" \
  -H "Content-Type: application/json" \
  -d '{"email":"test@example.com","password":"testpass123"}' \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['token'])")

# Protected endpoint
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/api/v1/opportunities" | python3 -m json.tool

# Verify free tier blocks restricted endpoint (use a free-tier token)
# Should return 403

# API key auth
API_KEY=$(curl -s -X POST "$BASE/api/v1/auth/login" \
  -H "Content-Type: application/json" \
  -d '{"email":"test@example.com","password":"testpass123"}' \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['api_key'])")
curl -s -H "X-API-Key: $API_KEY" "$BASE/api/v1/trends/leaderboard?limit=3" | python3 -m json.tool
```

### Phase 2 Acceptance Criteria

**Embeddings**
- [ ] `embedded` count grows over time, `pending` stays below 500
- [ ] `embedding_model` populated on > 95% of embedded items
- [ ] Embedder handles both EN and non-EN items

**Clustering**
- [ ] `trend_clusters` has > 10 active rows after 30 min
- [ ] Cluster labels are human-readable topics
- [ ] `cluster_id` set on > 50% of embedded items
- [ ] `trend_scores` contains positive cluster_ids (real clusters), not only negative (keyword fallback)

**Social spiders**
- [ ] `pipeline_health` shows `instagram` and `tiktok` with `status='ok'`
- [ ] `content_items` has rows with `source='instagram'` and `source='tiktok'`
- [ ] `audio_trends` table has data

**Opportunities**
- [ ] All 3 opportunity types appear in `opportunities` table
- [ ] `/api/v1/opportunities` returns non-empty response
- [ ] Dedup working: same cluster+type not re-inserted within 6h

**Auth**
- [ ] Register → JWT → protected endpoint: HTTP 200
- [ ] X-API-Key auth works
- [ ] Invalid token: HTTP 401
- [ ] Free tier blocked from `/api/v1/opportunities`: HTTP 403
- [ ] Open routes work without any auth header

**Pipeline health**
- [ ] No service restarted more than 2× in 24h
- [ ] No OOM kills (`docker stats` all services < 500MB RAM)
- [ ] Embedder not starving processor or collector (check Railway CPU graphs)

---

## Phase 2 Cost Summary

| Service | Cost/month |
|---------|-----------|
| Railway: collector (Redis sidecar) | $5 |
| Railway: processor (×2 instances) | $10 |
| Railway: embedder | $5 |
| Railway: clusterer | $5 |
| Railway: trend engine | $5 |
| Railway: opportunity engine | $5 |
| Railway: alert service | $5 |
| Railway: API | $5 |
| Neon PostgreSQL (free → $19 if > 0.5 GB) | $0–$19 |
| Cloudflare R2 | $0 |
| Resend (free: 3000/month) | $0 |
| **Total** | **$45–$64/mo** |

DB upgrade trigger: ~4 months at 500 items/day. Delay it with regular `VACUUM ANALYZE` and archiving old `raw_events` rows to R2.

---

## What Phase 3 Adds

- **Stripe integration** — $19 Free / $79 Pro / $299 Team, usage metering via `sent_alerts` + request logging
- **Trend forecasting** — Prophet on `trend_scores` time-series → `trend_forecasts` table
- **Creator brief generator** — Claude API call per trend → content angles, hook suggestions, format recommendations
- **Nitter spider** — Twitter/X public scraping for culture signals
- **CSV/JSON export API** — bulk export for Pro+ users
- **Rate limiting per tier** — Redis token bucket per `user_id`

You are now done with Phase 2.
