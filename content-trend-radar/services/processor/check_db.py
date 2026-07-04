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
        print("Connected. Counting tables...")
        for table in ["raw_events", "content_items", "audio_trends"]:
            try:
                res = await conn.execute(text(f"SELECT COUNT(*) FROM {table}"))
                count = res.scalar()
                print(f"{table}: {count} records")
            except Exception as e:
                print(f"Error reading {table}: {e}")

if __name__ == "__main__":
    import sys
    from dotenv import load_dotenv
    dotenv_path = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), '.env')
    load_dotenv(dotenv_path)
    asyncio.run(run())
