import asyncio
import os
import redis as redis_sync
from dotenv import load_dotenv

# Load environment
dotenv_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), '.env')
load_dotenv(dotenv_path)

# Set PYTHONPATH to project root programmatically if needed, but we will run with PYTHONPATH=.
from services.collector.spiders.instagram_spider import run_instagram_spider
from services.collector.spiders.tiktok_spider import run_tiktok_spider
from services.collector.spiders.audio_tracker import run_audio_tracker

async def main():
    print("Connecting to Redis...")
    redis_client = redis_sync.from_url(
        os.environ["REDIS_URL"],
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5,
    )
    
    # 1. Run TikTok spider for a single test hashtag to avoid rate limits
    print("\n--- Running TikTok Spider (1 hashtag: 'coding') ---")
    from services.collector.spiders import tiktok_spider
    # Temporarily override hashtags list to just 1 for speed
    original_hashtags = tiktok_spider.TRENDING_HASHTAGS
    tiktok_spider.TRENDING_HASHTAGS = ["coding"]
    try:
        tt_count = await run_tiktok_spider(redis_client)
        print(f"TikTok spider collected: {tt_count} items")
    except Exception as e:
        print(f"TikTok spider failed: {e}")
    finally:
        tiktok_spider.TRENDING_HASHTAGS = original_hashtags

    # 2. Inspect Redis for TikTok audio keys
    print("\nChecking Redis keys for audio...")
    keys = redis_client.keys("audio:*")
    print(f"Redis audio keys found: {keys}")
    for k in keys:
        members = redis_client.zrevrange(k, 0, 5, withscores=True)
        print(f"  {k} top members: {members}")

    # 4. Run Instagram spider for a single hashtag
    print("\n--- Running Instagram Spider (1 hashtag: 'reels') ---")
    from services.collector.spiders import instagram_spider
    original_ig_hashtags = instagram_spider.SEED_HASHTAGS
    instagram_spider.SEED_HASHTAGS = ["reels"]
    try:
        ig_count = await run_instagram_spider(redis_client)
        print(f"Instagram spider collected: {ig_count} items")
    except Exception as e:
        print(f"Instagram spider failed: {e}")
    finally:
        instagram_spider.SEED_HASHTAGS = original_ig_hashtags

    # 5. Check Redis again
    print("\nChecking Redis keys after Instagram run...")
    keys = redis_client.keys("audio:*")
    print(f"Redis audio keys: {keys}")
    for k in keys:
        members = redis_client.zrevrange(k, 0, 5, withscores=True)
        print(f"  {k} top members: {members}")

    # 6. Run Audio Tracker to aggregate counts into DB
    print("\n--- Running Audio Tracker ---")
    try:
        db_count = await run_audio_tracker(redis_client)
        print(f"Audio Tracker updated: {db_count} rows in DB")
    except Exception as e:
        print(f"Audio Tracker failed: {e}")

if __name__ == "__main__":
    asyncio.run(main())
