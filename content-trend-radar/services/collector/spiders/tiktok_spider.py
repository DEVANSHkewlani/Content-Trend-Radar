"""
TikTok Spider v2 — Dynamic trending content & audio discovery.
No hardcoded hashtags. Three data sources:

  1. TikTok Creative Center Trending Sounds API
     → Exact audio names, usage counts, growth rates, sample videos
  2. TikTok Creative Center Trending Hashtags API
     → Dynamically-discovered trending topics (replaces static SEED_HASHTAGS)
  3. TikTok Discover page (__NEXT_DATA__ JSON)
     → Content items, video metadata, music details

Interval: every 90 minutes.
"""
import asyncio
import json
import re
from datetime import datetime, timezone

import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.tiktok")

BASE = "https://www.tiktok.com"

# ── TikTok Creative Center API ─────────────────────────────────────────────
# The Creative Center exposes public REST endpoints for trending sounds
# and hashtags. No auth required — just standard browser-like headers.
CC_API_BASE = "https://ads.tiktok.com/creative_radar_api/v1/popular_trend"
CC_SOUND_URL = f"{CC_API_BASE}/sound/list"
CC_HASHTAG_URL = f"{CC_API_BASE}/hashtag/list"

CC_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://ads.tiktok.com/business/creativecenter/inspiration/popular/music/pc/en",
    "Origin": "https://ads.tiktok.com",
}

# Standard TikTok tag page headers (for __NEXT_DATA__ fallback)
TT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
        "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1"
    ),
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.tiktok.com/",
}

REGIONS = ["US", "GB", "IN", "BR", "DE"]


def track_audio(redis_client, audio_name: str, platform: str, sample_url: str, region: str):
    """Track a discovered audio in Redis sorted sets for the audio_tracker to aggregate."""
    if not audio_name or len(audio_name.strip()) < 3:
        return
    try:
        redis_client.zincrby(f"audio:{platform}:{region}", 1, audio_name.strip()[:200])
        redis_client.expire(f"audio:{platform}:{region}", 86400 * 7)
        if sample_url:
            redis_client.hset(f"audio_url:{platform}:{region}", audio_name.strip()[:200], sample_url[:500])
    except Exception as e:
        log.error(f"Audio track failed: {e}")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 1: Creative Center — Trending Sounds
# ══════════════════════════════════════════════════════════════════════════════

async def fetch_trending_sounds(client: httpx.AsyncClient, redis_client, region: str) -> int:
    """
    Query the TikTok Creative Center API for trending sounds in a region.
    Returns the count of audio items tracked.
    """
    count = 0
    try:
        params = {
            "period": "7",
            "page": "1",
            "limit": "50",
            "country_code": region,
            "sort_by": "popular",
        }
        r = await client.get(CC_SOUND_URL, params=params, headers=CC_HEADERS, timeout=15)
        r.raise_for_status()
        data = r.json()

        sound_list = data.get("data", {}).get("sound_list", [])
        if not sound_list:
            # Fallback: try alternate response structure
            sound_list = data.get("data", {}).get("list", [])

        log.info(f"TikTok CC: {len(sound_list)} trending sounds for {region}")

        for sound in sound_list:
            title = (sound.get("title") or sound.get("sound_name") or "").strip()
            author = (sound.get("author") or sound.get("creator_name") or "").strip()
            audio_name = f"{author} - {title}".strip(" -") if author else title
            if not audio_name or len(audio_name) < 3:
                continue

            usage = int(sound.get("usage_count", 0) or sound.get("video_cnt", 0) or 0)
            sound_id = str(sound.get("id", sound.get("clip_id", "")))
            # Build a sample URL pointing to the sound page
            sample_url = f"{BASE}/music/{title.replace(' ', '-')}-{sound_id}" if sound_id else ""

            # Track in Redis for the audio_tracker
            track_audio(redis_client, audio_name, "tiktok", sample_url, region)
            count += 1

            # Also emit a content event so this sound appears in our trend pipeline
            raw = {
                "sound_id": sound_id, "title": title, "author": author,
                "usage_count": usage, "region": region,
                "url": sample_url, "source_type": "creative_center_sound",
            }
            event = RawEvent(
                source="tiktok",
                source_id=f"tt_sound_{sound_id}_{region}",
                title=f"🎵 Trending Sound: {audio_name} ({usage:,} videos)",
                url=sample_url, body=f"Trending TikTok sound in {region}: {audio_name}",
                content_type="short", region=region,
                engagement={"usage_count": usage, "platform": "tiktok", "sound": audio_name},
                published_at=datetime.now(timezone.utc), raw_json=raw,
            )
            archive_event("tiktok", event.source_id, raw)
            redis_client.xadd("raw_events", event.to_stream_dict())

    except httpx.TimeoutException:
        log.warning(f"TikTok CC sounds API timeout for {region} (likely geo-blocked from India — will work on Railway/US hosting)")
    except httpx.HTTPStatusError as e:
        log.warning(f"TikTok CC sounds API HTTP {e.response.status_code} for {region}")
    except Exception as e:
        log.error(f"TikTok CC sounds failed for {region}: {type(e).__name__}: {e}")

    return count


# ══════════════════════════════════════════════════════════════════════════════
# Phase 2: Creative Center — Trending Hashtags (dynamic topic discovery)
# ══════════════════════════════════════════════════════════════════════════════

async def fetch_trending_hashtags(client: httpx.AsyncClient, region: str) -> list[str]:
    """
    Query the TikTok Creative Center for trending hashtags in a region.
    Returns a list of hashtag strings to use as dynamic search seeds.
    """
    try:
        params = {
            "period": "7",
            "page": "1",
            "limit": "30",
            "country_code": region,
            "sort_by": "popular",
        }
        r = await client.get(CC_HASHTAG_URL, params=params, headers=CC_HEADERS, timeout=15)
        r.raise_for_status()
        data = r.json()

        hashtag_list = data.get("data", {}).get("hashtag_list", [])
        if not hashtag_list:
            hashtag_list = data.get("data", {}).get("list", [])

        tags = []
        for h in hashtag_list:
            name = (h.get("hashtag_name") or h.get("title") or "").strip().lstrip("#")
            if name and len(name) >= 2:
                tags.append(name)

        log.info(f"TikTok CC: {len(tags)} trending hashtags for {region}")
        return tags

    except Exception as e:
        log.error(f"TikTok CC hashtags failed for {region}: {e}")
        return []


# ══════════════════════════════════════════════════════════════════════════════
# Phase 3: Scrape tag pages with dynamically-discovered hashtags
# ══════════════════════════════════════════════════════════════════════════════

def extract_next_data(html: str) -> dict:
    m = re.search(r'<script[^>]+id="__NEXT_DATA__"[^>]*>(.+?)</script>', html, re.DOTALL)
    if m:
        try:
            return json.loads(m.group(1))
        except Exception:
            pass
    return {}


def parse_hashtag_page(data: dict, hashtag: str) -> list[dict]:
    posts = []
    try:
        props = data.get("props", {}).get("pageProps", {})
        challenge = props.get("challengeInfo", {})
        stats = challenge.get("statsV2", challenge.get("stats", {}))
        video_count = int(stats.get("videoCount", 0))
        view_count = int(stats.get("viewCount", 0))

        for item in props.get("itemList", [])[:10]:
            music = item.get("music", {})
            sound = f"{music.get('authorName', '')} - {music.get('title', '')}".strip(" -")
            posts.append({
                "hashtag": hashtag, "video_id": item.get("id", ""),
                "desc": item.get("desc", "")[:200], "sound": sound,
                "play_count": item.get("stats", {}).get("playCount", 0),
                "like_count": item.get("stats", {}).get("diggCount", 0),
                "share_count": item.get("stats", {}).get("shareCount", 0),
                "video_count": video_count, "view_count": view_count,
            })

        if not posts and (video_count > 0 or view_count > 0):
            desc = challenge.get("challengeInfo", {}).get("challenge", {}).get("desc", "")
            posts.append({
                "hashtag": hashtag, "video_id": f"challenge_{hashtag}",
                "desc": desc or f"#{hashtag} challenge", "sound": "",
                "play_count": view_count, "like_count": 0, "share_count": 0,
                "video_count": video_count, "view_count": view_count,
            })
    except Exception as e:
        log.error(f"TikTok parse failed for #{hashtag}: {e}")
    return posts


async def scrape_tag_pages(
    client: httpx.AsyncClient, redis_client,
    hashtags: list[str], region: str,
) -> int:
    """Scrape TikTok tag pages using dynamically-discovered hashtags."""
    count = 0
    for hashtag in hashtags[:15]:  # Limit to 15 tags per cycle to avoid rate limits
        try:
            r = await client.get(
                f"{BASE}/tag/{hashtag}",
                headers=TT_HEADERS, follow_redirects=True, timeout=20,
            )
            r.raise_for_status()
            posts = parse_hashtag_page(extract_next_data(r.text), hashtag)
            if not posts:
                log.debug(f"TikTok: no posts for #{hashtag}")
                continue

            for post in posts:
                sound = post.get("sound", "")
                raw = {**post, "url": f"{BASE}/tag/{hashtag}", "region": region}
                event = RawEvent(
                    source="tiktok",
                    source_id=f"tt_{hashtag}_{post['video_id']}",
                    title=post["desc"] or f"#{hashtag} on TikTok",
                    url=f"{BASE}/tag/{hashtag}", body=post["desc"],
                    content_type="short", hashtags=[hashtag],
                    region=region,
                    engagement={
                        "play_count": post.get("play_count", 0),
                        "like_count": post.get("like_count", 0),
                        "share_count": post.get("share_count", 0),
                        "video_count": post.get("video_count", 0),
                        "platform": "tiktok", "sound": sound,
                    },
                    published_at=datetime.now(timezone.utc), raw_json=raw,
                )
                archive_event("tiktok", event.source_id, raw)
                redis_client.xadd("raw_events", event.to_stream_dict())
                count += 1

                if sound:
                    track_audio(redis_client, sound, "tiktok", f"{BASE}/tag/{hashtag}", region)

            await asyncio.sleep(4)

        except httpx.HTTPStatusError as e:
            log.error(f"TikTok HTTP {e.response.status_code} for #{hashtag}")
            if e.response.status_code == 429:
                await asyncio.sleep(60)
        except Exception as e:
            log.error(f"TikTok spider failed for #{hashtag}: {e}")

    return count


# ══════════════════════════════════════════════════════════════════════════════
# Main entry point
# ══════════════════════════════════════════════════════════════════════════════

async def run_tiktok_spider(redis_client) -> int:
    """
    Full TikTok scraping pipeline:
      1. Fetch trending sounds from Creative Center (all regions)
      2. Fetch trending hashtags from Creative Center (dynamic discovery)
      3. Scrape tag pages using discovered hashtags
    """
    total = 0

    async with httpx.AsyncClient(follow_redirects=True, timeout=20) as client:
        # Phase 1: Trending sounds from Creative Center
        for region in REGIONS:
            sound_count = await fetch_trending_sounds(client, redis_client, region)
            total += sound_count
            await asyncio.sleep(2)

        # Phase 2 + 3: Discover trending hashtags, then scrape their tag pages
        for region in REGIONS[:2]:  # Scrape tag pages for US and GB only (avoid TikTok blocks)
            hashtags = await fetch_trending_hashtags(client, region)
            if hashtags:
                tag_count = await scrape_tag_pages(client, redis_client, hashtags, region)
                total += tag_count
            await asyncio.sleep(3)

    log.info(f"TikTok: {total} total items collected")
    return total
