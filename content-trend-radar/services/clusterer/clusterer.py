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
from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

# Load env variables
load_dotenv()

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
            metric="euclidean",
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
                    (:label, :cat, :cnt, :srcs, CAST(:centroid AS vector), :kws, NOW(), TRUE)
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
            active_ids = list(cluster_label_to_db_id.values())
            await session.execute(text("""
                UPDATE trend_clusters SET is_active = FALSE
                WHERE NOT (id = ANY(CAST(:ids AS integer[]))) AND last_seen_at < NOW() - INTERVAL '2 hours'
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
                UPDATE content_items SET cluster_id = :cid WHERE id = CAST(:iid AS uuid)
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
