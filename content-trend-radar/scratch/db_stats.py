import asyncio
import os
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

async def run():
    db_url = os.environ.get("DATABASE_URL")
    if not db_url:
        print("DATABASE_URL not set!")
        return
        
    engine = create_async_engine(db_url)
    async with engine.connect() as conn:
        print("Connected. Querying stats...")
        
        # Raw events counts by source
        res = await conn.execute(text("SELECT source, COUNT(*), MIN(fetched_at), MAX(fetched_at) FROM raw_events GROUP BY source"))
        print("\n--- Raw Events by Source ---")
        for row in res.fetchall():
            print(f"Source: {row[0]}, Count: {row[1]}, Min: {row[2]}, Max: {row[3]}")
            
        # Content items counts by source
        res = await conn.execute(text("SELECT source, COUNT(*), MIN(created_at), MAX(created_at) FROM content_items GROUP BY source"))
        print("\n--- Content Items by Source ---")
        for row in res.fetchall():
            print(f"Source: {row[0]}, Count: {row[1]}, Min: {row[2]}, Max: {row[3]}")

        # Count from audio_trends
        res = await conn.execute(text("SELECT platform, COUNT(*) FROM audio_trends GROUP BY platform"))
        print("\n--- Audio Trends by Platform ---")
        for row in res.fetchall():
            print(f"Platform: {row[0]}, Count: {row[1]}")

        # Trend scores count
        res = await conn.execute(text("SELECT COUNT(*) FROM trend_scores"))
        print(f"\nTrend Scores: {res.scalar()} records")
        
        # Trend clusters count
        res = await conn.execute(text("SELECT COUNT(*) FROM trend_clusters"))
        print(f"Trend Clusters: {res.scalar()} records")

if __name__ == "__main__":
    from dotenv import load_dotenv
    dotenv_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), '.env')
    load_dotenv(dotenv_path)
    asyncio.run(run())
