import asyncio
import os
import json
from datetime import datetime, timedelta, timezone
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from dotenv import load_dotenv

dotenv_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), '.env')
load_dotenv(dotenv_path)

DATABASE_URL = os.environ.get("DATABASE_URL")

async def seed_forecasts():
    print("Connecting to DB...")
    engine = create_async_engine(DATABASE_URL, pool_size=1)
    
    async with AsyncSession(engine) as session:
        # Get all trend clusters
        rows = await session.execute(text("SELECT id, label FROM trend_clusters"))
        clusters = rows.fetchall()
        
        if not clusters:
            print("No clusters found! Seed specific creator data first.")
            return
            
        print(f"Generating mock forecasts for {len(clusters)} clusters...")
        now = datetime.now(timezone.utc).date()
        
        inserted = 0
        for cluster_id, label in clusters:
            # Let's write 7 days of predictions starting today
            for day in range(1, 8):
                forecast_date = now + timedelta(days=day)
                predicted_score = 75.0 + (day * 2.5) if "Ghost" in label or "Phonk" in label else 75.0 - (day * 1.5)
                predicted_score = max(10, min(99, predicted_score))
                
                lower = max(10, predicted_score - 8.0)
                upper = min(99, predicted_score + 8.0)
                
                await session.execute(text("""
                    INSERT INTO trend_forecasts (
                        cluster_id, forecast_date, predicted_score,
                        lower_bound, upper_bound, confidence, model_version
                    )
                    VALUES (:cid, :fdate, :score, :lower, :upper, :conf, 'prophet-mock-v1')
                    ON CONFLICT (cluster_id, forecast_date) DO UPDATE SET
                        predicted_score = EXCLUDED.predicted_score,
                        lower_bound = EXCLUDED.lower_bound,
                        upper_bound = EXCLUDED.upper_bound,
                        confidence = EXCLUDED.confidence
                """), {
                    "cid": cluster_id,
                    "fdate": forecast_date,
                    "score": round(predicted_score, 2),
                    "lower": round(lower, 2),
                    "upper": round(upper, 2),
                    "conf": 0.85,
                })
                inserted += 1
                
        await session.commit()
        print(f"Successfully seeded {inserted} trend forecasts!")

if __name__ == "__main__":
    asyncio.run(seed_forecasts())
