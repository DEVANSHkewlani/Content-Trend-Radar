import asyncio
import os
import asyncpg
import json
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
        rows = await conn.fetch("""
            SELECT id, url, title, body_text, region, engagement_raw, created_at
            FROM content_items
            WHERE source = 'instagram'
            ORDER BY created_at DESC
        """)
        print(f"Total Instagram items in DB: {len(rows)}")
        for idx, r in enumerate(rows):
            eng = json.loads(r['engagement_raw']) if isinstance(r['engagement_raw'], str) else r['engagement_raw']
            print(f"\n[{idx+1}] ID: {r['id']} | Region: {r['region']}")
            print(f"    URL: {r['url']}")
            print(f"    Title: {r['title']}")
            print(f"    Body: {r['body_text']}")
            print(f"    Engagement Raw (Audio details): {eng}")
            print(f"    Scraped At: {r['created_at']}")
            
        # Also query audio_trends for instagram
        audio_rows = await conn.fetch("""
            SELECT audio_name, platform, use_count, growth_rate, sample_urls, region
            FROM audio_trends
            WHERE platform = 'instagram'
            ORDER BY growth_rate DESC
        """)
        print(f"\nTotal Instagram Audio Trends in DB: {len(audio_rows)}")
        for idx, ar in enumerate(audio_rows):
            print(f"[{idx+1}] Name: {ar['audio_name']} | Region: {ar['region']} | Count: {ar['use_count']} | Growth: {ar['growth_rate']}%")
            print(f"    Sample URLs: {ar['sample_urls']}")
            
    finally:
        await conn.close()

if __name__ == "__main__":
    asyncio.run(main())
