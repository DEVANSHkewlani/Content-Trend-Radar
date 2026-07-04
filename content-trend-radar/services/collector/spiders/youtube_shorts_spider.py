"""
YouTube Shorts Trending Spider — Dynamic trending Shorts + audio extraction.
No hardcoded channels or tags. Discovers trending content from:

  1. YouTube Trending Shorts page (trending?bp=... with Shorts filter)
     → Parses ytInitialData embedded JSON for video titles, channels, view counts
  2. YouTube Music Charts RSS / trending music page
     → Extracts currently trending songs used in Shorts

Audio Extraction:
  YouTube embeds video metadata in `ytInitialData` JSON inside the HTML.
  Each video entry can contain music attribution in `musicDescriptionCarouselRenderer`
  or in the video description text (patterns like "Music: Song Name" or "🎵 Song").

Interval: every 60 minutes.
"""
import asyncio
import json
import re
from datetime import datetime, timezone

import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.youtube_shorts")

# YouTube Shorts explore pages (music-focused + trending hashtags)
YT_SHORTS_HASHTAGS = [
    "shorts",
    "shortsviral",
    "music",
    "trending",
    "trendingshorts",
    "viral",
]
YT_SHORTS_MUSIC_URLS = [f"https://www.youtube.com/hashtag/{tag}" for tag in YT_SHORTS_HASHTAGS]


HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9",
    "Accept": "text/html,application/xhtml+xml",
}

DEFAULT_REGION = "US"


def track_audio(redis_client, audio_name: str, sample_url: str, region: str):
    """Track discovered audio in Redis sorted sets."""
    if not audio_name or len(audio_name.strip()) < 3:
        return
    clean = audio_name.strip()[:200]
    try:
        redis_client.zincrby(f"audio:youtube_shorts:{region}", 1, clean)
        redis_client.expire(f"audio:youtube_shorts:{region}", 86400 * 7)
        if sample_url:
            redis_client.hset(f"audio_url:youtube_shorts:{region}", clean, sample_url[:500])
    except Exception as e:
        log.error(f"Audio track failed: {e}")


def extract_yt_initial_data(html: str) -> dict:
    """Extract ytInitialData JSON from YouTube page HTML."""
    # YouTube embeds initial data in a script tag
    patterns = [
        r'var\s+ytInitialData\s*=\s*({.+?});\s*</script>',
        r'window\["ytInitialData"\]\s*=\s*({.+?});\s*',
    ]
    for pattern in patterns:
        m = re.search(pattern, html, re.DOTALL)
        if m:
            try:
                return json.loads(m.group(1))
            except Exception:
                continue
    return {}


def extract_music_from_text(text: str) -> str:
    """Extract music/audio name from video description text."""
    patterns = [
        r"(?:Music|Song|Audio|Track|Sound)[:\s]+[\"']?([^\n\"'#@]{3,60})[\"']?",
        r"🎵\s*([^\n#@]{3,60})",
        r"♫\s*([^\n#@]{3,60})",
        r"(?:Original sound|original audio)\s*[-–—]\s*([^\n#@]{3,60})",
    ]
    for p in patterns:
        m = re.search(p, text, re.I)
        if m:
            return m.group(1).strip()[:100]
    return ""


def parse_trending_videos(data: dict) -> list[dict]:
    """Parse ytInitialData JSON to extract trending Shorts metadata."""
    videos = []

    def walk(obj):
        """Recursively walk the JSON tree looking for video renderers."""
        if isinstance(obj, dict):
            # Check for video renderer objects
            for key in ["richItemRenderer", "videoRenderer", "gridVideoRenderer",
                        "reelItemRenderer", "shortsLockupViewModel"]:
                if key in obj:
                    renderer = obj[key]
                    video = extract_video_info(renderer)
                    if video:
                        videos.append(video)

            for v in obj.values():
                walk(v)
        elif isinstance(obj, list):
            for item in obj:
                walk(item)

    walk(data)
    return videos


from typing import Optional


def extract_video_info(renderer: dict) -> Optional[dict]:
    """Extract video metadata from a YouTube renderer object."""
    # Handle different renderer types
    content = renderer.get("content", renderer)
    video_renderer = content.get("videoRenderer", content.get("reelItemRenderer", content))

    video_id = (
        video_renderer.get("videoId", "")
        or renderer.get("videoId", "")
        or renderer.get("onTap", {}).get("innertubeCommand", {}).get("reelWatchEndpoint", {}).get("videoId", "")
    )
    if not video_id:
        return None

    # Title
    title_obj = video_renderer.get("title", video_renderer.get("headline", {}))
    if isinstance(title_obj, dict):
        title = (
            title_obj.get("simpleText", "")
            or "".join(r.get("text", "") for r in title_obj.get("runs", []))
        )
    elif isinstance(title_obj, str):
        title = title_obj
    else:
        title = ""

    if not title:
        return None

    # View count
    view_text = ""
    view_count_obj = video_renderer.get("viewCountText", video_renderer.get("shortViewCountText", {}))
    if isinstance(view_count_obj, dict):
        view_text = view_count_obj.get("simpleText", "")
        if not view_text:
            view_text = "".join(r.get("text", "") for r in view_count_obj.get("runs", []))
    view_count = parse_view_count(view_text)

    # Channel name
    channel = ""
    channel_obj = video_renderer.get("ownerText", video_renderer.get("longBylineText", {}))
    if isinstance(channel_obj, dict):
        channel = "".join(r.get("text", "") for r in channel_obj.get("runs", []))

    # Description (for audio extraction)
    desc = ""
    desc_obj = video_renderer.get("descriptionSnippet", {})
    if isinstance(desc_obj, dict):
        desc = "".join(r.get("text", "") for r in desc_obj.get("runs", []))

    # Check if it's a Short
    is_short = False
    badges = video_renderer.get("badges", [])
    for badge in badges:
        badge_text = str(badge)
        if "short" in badge_text.lower():
            is_short = True
    # Also check title and navigation
    if "#shorts" in title.lower() or "#short" in title.lower():
        is_short = True
    if video_renderer.get("navigationEndpoint", {}).get("reelWatchEndpoint"):
        is_short = True

    # Music attribution
    music = extract_music_from_text(desc) or extract_music_from_text(title)

    return {
        "video_id": video_id,
        "title": title.strip()[:300],
        "channel": channel.strip(),
        "view_count": view_count,
        "description": desc[:500],
        "is_short": is_short,
        "music": music,
        "url": f"https://www.youtube.com/shorts/{video_id}",
    }


def parse_view_count(text: str) -> int:
    """Parse view count strings like '1.2M views', '423K views'."""
    if not text:
        return 0
    text = text.replace(",", "").replace(" views", "").replace(" view", "").strip()
    try:
        if "M" in text or "m" in text:
            return int(float(text.replace("M", "").replace("m", "")) * 1_000_000)
        elif "K" in text or "k" in text:
            return int(float(text.replace("K", "").replace("k", "")) * 1_000)
        elif "B" in text or "b" in text:
            return int(float(text.replace("B", "").replace("b", "")) * 1_000_000_000)
        else:
            return int(float(text))
    except (ValueError, TypeError):
        return 0


async def scrape_shorts_hashtag_pages(client: httpx.AsyncClient, redis_client) -> int:
    """Scrape YouTube Shorts hashtag pages for additional trending content."""
    count = 0
    for url in YT_SHORTS_MUSIC_URLS:
        try:
            r = await client.get(url, headers=HEADERS, timeout=20)
            r.raise_for_status()
            data = extract_yt_initial_data(r.text)
            if not data:
                continue

            videos = parse_trending_videos(data)
            log.info(f"YouTube Shorts: {len(videos)} videos from {url.split('/')[-1]}")

            for video in videos:
                if not video.get("is_short", True):
                    continue  # Skip non-shorts on hashtag pages

                raw = {**video, "source_page": url}
                event = RawEvent(
                    source="youtube_shorts",
                    source_id=f"yts_{video['video_id']}",
                    title=video["title"],
                    url=video["url"],
                    body=video.get("description", ""),
                    content_type="short",
                    region=DEFAULT_REGION,
                    engagement={
                        "views": video.get("view_count", 0),
                        "channel": video.get("channel", ""),
                        "is_short": True,
                        "music": video.get("music", ""),
                        "platform": "youtube_shorts",
                    },
                    published_at=datetime.now(timezone.utc),
                    raw_json=raw,
                )
                archive_event("youtube_shorts", event.source_id, raw)
                redis_client.xadd("raw_events", event.to_stream_dict())
                count += 1

                music = video.get("music", "")
                if music:
                    track_audio(redis_client, music, video["url"], DEFAULT_REGION)

            await asyncio.sleep(2)

        except Exception as e:
            log.error(f"YouTube Shorts hashtag scrape failed for {url}: {e}")

    return count


async def run_youtube_shorts_spider(redis_client) -> int:
    """
    Full YouTube Shorts scraping pipeline:
      Scrapes dynamic hashtag pages (shorts, shortsviral, music, trending, etc.)
    """
    total = 0

    async with httpx.AsyncClient(follow_redirects=True) as client:
        hashtag_count = await scrape_shorts_hashtag_pages(client, redis_client)
        total += hashtag_count

    log.info(f"YouTube Shorts: {total} total items collected")
    return total
