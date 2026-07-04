import asyncio
import os
import asyncpg
from dotenv import load_dotenv

# Load env file
dotenv_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), '.env')
load_dotenv(dotenv_path)

async def main():
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        print("DATABASE_URL not found")
        return
    clean_url = db_url.replace("postgresql+asyncpg://", "postgresql://")
    conn = await asyncpg.connect(clean_url)
    try:
        opps = await conn.fetch("""
            SELECT id, cluster_id, opportunity_type, title, description, competition_level, urgency_hours, target_region, score, created_at
            FROM opportunities
            ORDER BY created_at DESC
        """)
        print(f"Total opportunities in DB: {len(opps)}")
        for idx, o in enumerate(opps):
            print(f"\n[{idx+1}] Type: {o['opportunity_type']} | Score: {o['score']} | Target Region: {o['target_region'] or 'Global'}")
            print(f"    Title: {o['title']}")
            print(f"    Description: {o['description']}")
            print(f"    Competition: {o['competition_level']} | Urgency: {o['urgency_hours']} hours")
            print(f"    Created: {o['created_at']}")
    finally:
        await conn.close()

if __name__ == "__main__":
    asyncio.run(main())
