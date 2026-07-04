"""
Audio Trend Tracker — aggregates Redis audio sorted sets into audio_trends table.
Supports regional splitting (e.g. US, IN).
Runs every 6 hours.
"""
import asyncio
import os
from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

from shared.logger import get_logger

log = get_logger("collector.audio_tracker")

engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=3, pool_pre_ping=True)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

PLATFORMS = ["instagram", "tiktok", "youtube_shorts"]
REGIONS = ["US", "IN", "GLOBAL", "GB", "DE", "BR"]
TOP_N = 50


async def run_audio_tracker(redis_client) -> int:
    count = 0
    async with AsyncSessionLocal() as session:
        for platform in PLATFORMS:
            # ── A. Perform Global Aggregation in Redis ───────────────────────
            try:
                # Find all regional keys for this platform (e.g. audio:tiktok:US, audio:tiktok:GB, etc.)
                regional_keys = [k for k in redis_client.keys(f"audio:{platform}:*") if not k.endswith(":GLOBAL")]
                global_key = f"audio:{platform}:GLOBAL"
                
                if regional_keys:
                    # zunionstore aggregates scores by summing them by default
                    redis_client.zunionstore(global_key, regional_keys)
                    redis_client.expire(global_key, 86400 * 7)
                    log.info(f"Audio Tracker: aggregated {len(regional_keys)} regional keys into {global_key}")
                else:
                    log.debug(f"Audio Tracker: no regional keys found to aggregate for {platform}")

                # Merge regional sample URL hashes
                global_url_key = f"audio_url:{platform}:GLOBAL"
                regional_url_keys = [k for k in redis_client.keys(f"audio_url:{platform}:*") if not k.endswith(":GLOBAL")]
                for r_url_key in regional_url_keys:
                    urls = redis_client.hgetall(r_url_key)
                    if urls:
                        redis_client.hset(global_url_key, mapping=urls)
                if regional_url_keys:
                    redis_client.expire(global_url_key, 86400 * 7)
            except Exception as agg_err:
                log.error(f"Audio Tracker global aggregation failed for {platform}: {agg_err}")

            # ── B. Process and Save each Region to DB ────────────────────────
            for region in REGIONS:
                try:
                    redis_key = f"audio:{platform}:{region}"
                    top_sounds = redis_client.zrevrange(redis_key, 0, TOP_N - 1, withscores=True)
                except Exception as e:
                    # If key does not exist yet or fails, skip silently (standard for unrun regional crawls)
                    continue

                for audio_name, use_count in top_sounds:
                    if not audio_name or len(audio_name.strip()) < 3:
                        continue
                    sample_url = ""
                    try:
                        sample_url = redis_client.hget(f"audio_url:{platform}:{region}", audio_name) or ""
                    except Exception:
                        pass

                    # Growth rate from Redis history list
                    growth_rate = 0.0
                    history_key = f"audio_history:{platform}:{region}:{audio_name}"
                    try:
                        prev = redis_client.lindex(history_key, -1)
                        prev_count = float(prev) if prev else 0
                        if prev_count > 0:
                            growth_rate = ((use_count - prev_count) / prev_count) * 100
                        else:
                            growth_rate = 0.0
                        redis_client.rpush(history_key, use_count)
                        redis_client.ltrim(history_key, -24, -1)
                        redis_client.expire(history_key, 86400 * 7)
                    except Exception:
                        pass

                    try:
                        await session.execute(text("""
                            INSERT INTO audio_trends
                                (audio_name, platform, region, use_count, growth_rate, last_seen_at, sample_urls)
                            VALUES
                                (:audio, :platform, :region, :count, :growth, NOW(), ARRAY[:url])
                            ON CONFLICT (audio_name, platform, region) DO UPDATE SET
                                use_count    = EXCLUDED.use_count,
                                growth_rate  = EXCLUDED.growth_rate,
                                last_seen_at = NOW(),
                                sample_urls  = CASE
                                    WHEN :url = ANY(audio_trends.sample_urls) THEN audio_trends.sample_urls
                                    ELSE audio_trends.sample_urls || CAST(ARRAY[:url] AS text[])
                                END
                        """), {
                            "audio": audio_name.strip()[:200], "platform": platform, "region": region,
                            "count": int(use_count), "growth": round(growth_rate, 2),
                            "url": sample_url[:500] if sample_url else "",
                        })
                        count += 1
                    except Exception as e:
                        log.error(f"Audio DB write failed for {audio_name} ({platform}:{region}): {e}")

        await session.commit()

    log.info(f"Audio tracker: {count} audio trends updated")
    return count

