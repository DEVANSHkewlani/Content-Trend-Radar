"""Seed 20 days of historical trend scores for 5 clusters to enable Prophet forecasting."""
import asyncio
import os
import random
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
load_dotenv()
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession

CLUSTER_IDS = [843, 845, 884, 885, 831]

async def seed_history():
    engine = create_async_engine(os.environ['DATABASE_URL'])
    now = datetime.now(timezone.utc)
    
    async with AsyncSession(engine) as session:
        # Check which IDs actually exist in trend_clusters
        existing_rows = await session.execute(text(
            "SELECT id FROM trend_clusters WHERE id = ANY(:ids)"
        ), {"ids": CLUSTER_IDS})
        existing_ids = [r[0] for r in existing_rows.fetchall()]
        
        if not existing_ids:
            print("No matching cluster IDs found in trend_clusters! Seeding dynamically from active clusters.")
            active_rows = await session.execute(text(
                "SELECT id FROM trend_clusters WHERE is_active = TRUE LIMIT 5"
            ))
            existing_ids = [r[0] for r in active_rows.fetchall()]
            
        print(f"Seeding 20 days of trend scores history for clusters: {existing_ids}")
        
        inserted = 0
        for cid in existing_ids:
            # Delete any existing scores for this cluster to avoid duplicates
            await session.execute(text(
                "DELETE FROM trend_scores WHERE cluster_id = :cid"
            ), {"cid": cid})
            
            base_score = random.randint(40, 60)
            for day in range(20, -1, -1):
                scored_at = now - timedelta(days=day)
                # Gradually rising trend score with noise
                trend_score = min(100.0, max(0.0, base_score + (20 - day) * 1.5 + random.uniform(-5, 5)))
                
                await session.execute(text("""
                    INSERT INTO trend_scores (cluster_id, scored_at, trend_score, velocity, status, sources)
                    VALUES (:cid, :ds, :y, 1.2, 'exploding', ARRAY['instagram', 'youtube_shorts'])
                """), {
                    "cid": cid,
                    "ds": scored_at,
                    "y": round(trend_score, 2)
                })
                inserted += 1
                
        await session.commit()
        print(f"Seeded {inserted} trend_scores history records successfully!")

if __name__ == "__main__":
    asyncio.run(seed_history())
