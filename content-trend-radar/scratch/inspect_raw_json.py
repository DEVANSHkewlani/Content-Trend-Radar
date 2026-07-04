import asyncio
import os
import json
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

async def run():
    db_url = os.environ.get("DATABASE_URL")
    if not db_url:
        print("DATABASE_URL not set!")
        return
        
    engine = create_async_engine(db_url)
    async with engine.connect() as conn:
        print("Querying samples from raw_events...")
        
        sources = ["hackernews", "reddit", "rss", "youtube_rss", "google_trends", "github", "product_hunt", "arxiv", "wikipedia", "instagram", "youtube_shorts"]
        for source in sources:
            res = await conn.execute(text("SELECT source, source_id, raw_json FROM raw_events WHERE source = :src LIMIT 1"), {"src": source})
            row = res.fetchone()
            if row:
                print(f"\n================ SOURCE: {row[0]} ================")
                print(f"Source ID: {row[1]}")
                raw_data = row[2]
                if isinstance(raw_data, str):
                    raw_data = json.loads(raw_data)
                print("Keys:", list(raw_data.keys()))
                print("Sample preview (up to 300 chars of stringified json):")
                print(json.dumps(raw_data)[:300])

if __name__ == "__main__":
    from dotenv import load_dotenv
    dotenv_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), '.env')
    load_dotenv(dotenv_path)
    asyncio.run(run())
