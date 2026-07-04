"""
Test script for the rewritten social spiders.
Runs each spider individually and reports results.
"""
import asyncio
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../services/collector"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from dotenv import load_dotenv
load_dotenv(os.path.join(os.path.dirname(__file__), "../.env"))

import redis as redis_sync
from shared.logger import get_logger

log = get_logger("test_spiders_v2")


async def test_tiktok():
    from spiders.tiktok_spider import run_tiktok_spider
    log.info("=" * 60)
    log.info("TESTING TIKTOK SPIDER v2")
    log.info("=" * 60)
    r = redis_sync.from_url(os.environ["REDIS_URL"], decode_responses=True)
    count = await run_tiktok_spider(r)
    log.info(f"TikTok result: {count} items collected")

    # Check Redis for tracked audio
    for region in ["US", "GB"]:
        key = f"audio:tiktok:{region}"
        sounds = r.zrevrange(key, 0, 9, withscores=True)
        if sounds:
            log.info(f"  Top TikTok sounds ({region}):")
            for name, score in sounds:
                log.info(f"    🎵 {name} ({int(score)} mentions)")
    return count


async def test_youtube_shorts():
    from spiders.youtube_shorts_spider import run_youtube_shorts_spider
    log.info("=" * 60)
    log.info("TESTING YOUTUBE SHORTS SPIDER")
    log.info("=" * 60)
    r = redis_sync.from_url(os.environ["REDIS_URL"], decode_responses=True)
    count = await run_youtube_shorts_spider(r)
    log.info(f"YouTube Shorts result: {count} items collected")

    # Check Redis for tracked audio
    key = "audio:youtube_shorts:US"
    sounds = r.zrevrange(key, 0, 9, withscores=True)
    if sounds:
        log.info("  Top YouTube Shorts sounds (US):")
        for name, score in sounds:
            log.info(f"    🎵 {name} ({int(score)} mentions)")
    return count


async def test_instagram():
    from spiders.instagram_spider import run_instagram_spider
    log.info("=" * 60)
    log.info("TESTING INSTAGRAM SPIDER v2")
    log.info("=" * 60)
    r = redis_sync.from_url(os.environ["REDIS_URL"], decode_responses=True)
    count = await run_instagram_spider(r)
    log.info(f"Instagram result: {count} items collected")

    # Check Redis for tracked audio
    key = "audio:instagram:US"
    sounds = r.zrevrange(key, 0, 9, withscores=True)
    if sounds:
        log.info("  Top Instagram sounds (US):")
        for name, score in sounds:
            log.info(f"    🎵 {name} ({int(score)} mentions)")
    return count


async def test_audio_tracker():
    from spiders.audio_tracker import run_audio_tracker
    log.info("=" * 60)
    log.info("TESTING AUDIO TRACKER")
    log.info("=" * 60)
    r = redis_sync.from_url(os.environ["REDIS_URL"], decode_responses=True)
    count = await run_audio_tracker(r)
    log.info(f"Audio Tracker result: {count} trends updated")
    return count


async def main():
    spider = sys.argv[1] if len(sys.argv) > 1 else "all"

    if spider in ("tiktok", "all"):
        await test_tiktok()

    if spider in ("youtube", "yt", "all"):
        await test_youtube_shorts()

    if spider in ("instagram", "ig", "all"):
        await test_instagram()

    if spider in ("audio", "tracker", "all"):
        await test_audio_tracker()

    log.info("Done!")


if __name__ == "__main__":
    asyncio.run(main())
