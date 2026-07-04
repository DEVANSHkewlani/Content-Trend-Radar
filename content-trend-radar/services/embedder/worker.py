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
from dotenv import load_dotenv
from sentence_transformers import SentenceTransformer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

from shared.logger import get_logger

# Load environment variables from .env file
load_dotenv()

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
            SET embedding       = CAST(:vec AS vector),
                embedding_model = :model,
                needs_embedding = FALSE
            WHERE id = CAST(:id AS uuid)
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
