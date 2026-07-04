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
        print("Altering audio_trends table...")
        await conn.execute("""
            -- Add region column if not exists
            ALTER TABLE audio_trends ADD COLUMN IF NOT EXISTS region TEXT DEFAULT 'US';
            
            -- Drop constraint on (audio_name, platform) if exists
            ALTER TABLE audio_trends DROP CONSTRAINT IF EXISTS audio_trends_audio_name_platform_key;
            
            -- Add constraint on (audio_name, platform, region)
            ALTER TABLE audio_trends DROP CONSTRAINT IF EXISTS audio_trends_audio_name_platform_region_key;
            ALTER TABLE audio_trends ADD CONSTRAINT audio_trends_audio_name_platform_region_key UNIQUE(audio_name, platform, region);
            
            -- Also add index for region-specific sorting
            CREATE INDEX IF NOT EXISTS audio_trends_region_idx ON audio_trends (platform, region, growth_rate DESC);
        """)
        print("Table altered successfully!")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        await conn.close()

if __name__ == "__main__":
    asyncio.run(main())
