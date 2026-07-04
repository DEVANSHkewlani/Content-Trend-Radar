"""
YouTube RSS Spider — zero API quota
Collects: latest videos from 300+ channels via RSS
Also: Shorts-tagged videos separately (content_type='short')
Interval: every 60 minutes
Rate limit: 0.3s between feeds
Signal type: video trend velocity, format trends, topic emergence

The key insight (from master guide):
  YouTube Shorts trends LEAD Instagram/TikTok by 24–72h.
  Tag Shorts separately so the trend engine can weight them differently.
"""
import asyncio
import re
from datetime import datetime, timezone

import feedparser
import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.youtube_rss")

YT_RSS_BASE = "https://www.youtube.com/feeds/videos.xml?channel_id={channel_id}"

# Channel IDs organized by niche — expand aggressively
# Find channel IDs: youtube.com/@ChannelName → view source → search "channelId"
CHANNELS = {
    "ai_ml": [
        "UCbmNph6atAoGfqLoCL_duAg",   # Andrej Karpathy
        "UCWX3yGbODI3RWfMshcSGJhQ",   # Two Minute Papers
        "UCnUYZLuoy1rq1aVMwx4aTzw",   # Yannic Kilcher
        "UCZHmQk67mSJgfCCTn7xBfew",   # Lex Fridman
        "UC0RhatS1pyxInC00YKjjBqQ",   # Marques Brownlee (MKBHD)
    ],
    "tech_shorts": [
        "UCXuqSBlHAE6Xw-yeJA0Tunw",   # Linus Tech Tips
        "UC9-y-6csu5WGm29I7JiwpnA",   # Computerphile
        "UCVls1GmFKf6WlTraIb_IaJg",   # DesignCourse
    ],
    "creator_economy": [
        "UCpko_-a4wgz2u_DgDgd9fqA",   # Ali Abdaal
        "UCG-KntY7aVnIGXYEBQvmBAQ",   # Thomas Frank
        "UCj9NJqEzp-ZSUiBpgmFiFpg",   # Nathaniel Drew
    ],
    "business_finance": [
        "UCL_qhgtOy0dy1Agp8vkySQg",   # MrBeast (trending signals)
        "UCnUYZLuoy1rq1aVMwx4aTzw",   # Y Combinator
    ],
}

MAX_VIDEOS_PER_CHANNEL = 10


def is_short(entry: dict) -> bool:
    """Detect YouTube Shorts by title/description markers."""
    title = (entry.get("title") or "").lower()
    summary = (entry.get("summary") or "").lower()
    return "#shorts" in title or "#short" in title or "#shorts" in summary


def extract_mentioned_audio(text: str) -> str:
    """Extract audio name from description if mentioned."""
    patterns = [
        r"(?:sound|audio|music|song)[:\s]+([^\n#@]{3,60})",
        r"🎵\s*([^\n#@]{3,60})",
    ]
    for p in patterns:
        m = re.search(p, text, re.I)
        if m:
            return m.group(1).strip()[:80]
    return ""


async def fetch_channel_feed(
    client: httpx.AsyncClient, channel_id: str, niche: str
) -> list[RawEvent]:
    url = YT_RSS_BASE.format(channel_id=channel_id)
    events = []
    try:
        r = await client.get(url, timeout=15)
        r.raise_for_status()
        feed = feedparser.parse(r.text)
        channel_name = feed.feed.get("title", channel_id)

        for entry in feed.entries[:MAX_VIDEOS_PER_CHANNEL]:
            title = (entry.get("title") or "").strip()
            if not title:
                continue

            video_id = entry.get("yt_videoid", "")
            link = entry.get("link", f"https://youtube.com/watch?v={video_id}")
            desc = (entry.get("summary") or entry.get("description") or "")[:500]
            audio_mention = extract_mentioned_audio(desc)

            short = is_short(entry)
            content_type = "short" if short else "video"

            # View count comes from media:statistics in the RSS
            # feedparser exposes this as entry.media_statistics
            view_count = 0
            try:
                stats = getattr(entry, "media_statistics", None)
                if stats:
                    view_count = int(stats.get("views", 0))
            except Exception:
                pass

            raw = {
                "video_id": video_id, "title": title, "channel": channel_name,
                "channel_id": channel_id, "niche": niche, "is_short": short,
                "view_count": view_count, "audio_mention": audio_mention,
            }

            event = RawEvent(
                source="youtube_rss",
                source_id=video_id or f"yt_{channel_id}_{title[:30]}",
                title=title,
                url=link,
                body=desc,
                content_type=content_type,
                engagement={
                    "views": view_count,
                    "niche": niche,
                    "channel": channel_name,
                    "is_short": short,
                    "audio_mention": audio_mention,
                },
                published_at=datetime(*entry.published_parsed[:6], tzinfo=timezone.utc)
                    if entry.get("published_parsed") else None,
                raw_json=raw,
            )
            events.append(event)

    except Exception as e:
        log.error(f"YouTube RSS failed for channel {channel_id}: {e}")
    return events


async def run_youtube_rss_spider(redis_client) -> int:
    count = 0
    all_channels = [(niche, cid) for niche, ids in CHANNELS.items() for cid in ids]

    async with httpx.AsyncClient(
        headers={"User-Agent": "TrendRadar/1.0"},
        follow_redirects=True,
    ) as client:
        sem = asyncio.Semaphore(8)

        async def fetch_bounded(niche, cid):
            async with sem:
                await asyncio.sleep(0.3)
                return await fetch_channel_feed(client, cid, niche)

        results = await asyncio.gather(
            *[fetch_bounded(n, c) for n, c in all_channels],
            return_exceptions=True
        )

        for result in results:
            if isinstance(result, (Exception, BaseException)):
                continue
            for event in result:
                r2_path = archive_event("youtube_rss", event.source_id, event.raw_json)
                stream_data = event.to_stream_dict()
                if r2_path:
                    stream_data["r2_path"] = r2_path
                redis_client.xadd("raw_events", stream_data)
                count += 1

    log.info(f"YouTube RSS: {count} events collected from {len(all_channels)} channels")
    return count
