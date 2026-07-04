"""
News RSS Spider — feedparser, 200+ feeds
Collects: articles from tech, business, creator economy, and general news
Interval: every 30 minutes
Rate limit: 0.5s sleep between feeds (polite)
Signal type: mainstream narrative confirmation, topic emergence
"""
from __future__ import annotations
import asyncio
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import feedparser
import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.rss")

# Organized by category — add more feeds as you discover them
RSS_FEEDS = {
    "tech": [
        "https://techcrunch.com/feed/",
        "https://www.theverge.com/rss/index.xml",
        "https://feeds.arstechnica.com/arstechnica/index",
        "https://www.wired.com/feed/rss",
        "https://feeds.feedburner.com/venturebeat/SZYF",
        "https://thenextweb.com/feed/",
        "https://www.zdnet.com/news/rss.xml",
        "https://www.cnet.com/rss/news/",
        "https://mashable.com/feeds/rss/all",
        "https://gizmodo.com/rss",
    ],
    "ai": [
        "https://openai.com/blog/rss.xml",
        "https://huggingface.co/blog/feed.xml",
        "https://www.deepmind.com/blog/rss.xml",
        "https://bair.berkeley.edu/blog/feed.xml",
        "https://distill.pub/rss.xml",
    ],
    "business": [
        "https://feeds.bloomberg.com/technology/news.rss",
        "https://fortune.com/feed/",
        "https://www.businessinsider.com/rss",
        "https://feeds.reuters.com/reuters/businessNews",
        "https://www.economist.com/business/rss.xml",
    ],
    "creator_economy": [
        "https://www.socialmediaexaminer.com/feed/",
        "https://buffer.com/resources/rss/",
        "https://sproutsocial.com/insights/feed/",
        "https://blog.hootsuite.com/feed/",
        "https://neilpatel.com/blog/feed/",
        "https://copyblogger.com/feed/",
    ],
    "india_tech": [
        "https://inc42.com/feed/",
        "https://yourstory.com/feed",
        "https://entrackr.com/feed/",
        "https://www.medianama.com/feed/",
        "https://www.financialexpress.com/industry/technology/feed/",
    ],
    "product_design": [
        "https://uxdesign.cc/feed",
        "https://www.smashingmagazine.com/feed/",
        "https://css-tricks.com/feed/",
        "https://alistapart.com/main/feed/",
    ],
}

MAX_ITEMS_PER_FEED = 10     # collect at most 10 articles per feed per run
FETCH_TIMEOUT = 15          # seconds


def parse_date(entry) -> datetime | None:
    """Try multiple date fields from RSS entries."""
    for field in ("published_parsed", "updated_parsed"):
        val = entry.get(field)
        if val:
            try:
                return datetime(*val[:6], tzinfo=timezone.utc)
            except Exception:
                pass
    # Try published string
    pub = entry.get("published", "")
    if pub:
        try:
            return parsedate_to_datetime(pub)
        except Exception:
            pass
    return None


async def fetch_feed(client: httpx.AsyncClient, url: str) -> list:
    """Fetch and parse a single RSS feed. Returns list of entries."""
    try:
        r = await client.get(url, timeout=FETCH_TIMEOUT)
        r.raise_for_status()
        feed = feedparser.parse(r.text)
        return feed.entries[:MAX_ITEMS_PER_FEED]
    except Exception as e:
        log.error(f"RSS fetch failed: {url} — {e}")
        return []


async def run_rss_spider(redis_client) -> int:
    count = 0
    all_feeds = [(cat, url) for cat, urls in RSS_FEEDS.items() for url in urls]

    async with httpx.AsyncClient(
        headers={"User-Agent": "TrendRadar/1.0 RSS Reader"},
        follow_redirects=True,
    ) as client:
        # Process feeds with bounded concurrency (don't hammer all at once)
        sem = asyncio.Semaphore(10)

        async def fetch_bounded(cat, url):
            async with sem:
                await asyncio.sleep(0.2)  # slight delay between batches
                return cat, url, await fetch_feed(client, url)

        results = await asyncio.gather(
            *[fetch_bounded(cat, url) for cat, url in all_feeds],
            return_exceptions=True
        )

        for result in results:
            if isinstance(result, Exception):
                continue
            cat, url, entries = result

            for entry in entries:
                title = entry.get("title", "").strip()
                if not title:
                    continue

                link = entry.get("link", "")
                summary = entry.get("summary", "") or entry.get("description", "")
                # Strip HTML from summary
                import re
                summary = re.sub(r"<[^>]+>", " ", summary).strip()[:500]

                raw = {
                    "title": title, "link": link, "summary": summary,
                    "category": cat, "feed_url": url,
                    "author": entry.get("author", ""),
                    "tags": [t.get("term","") for t in entry.get("tags", [])],
                }

                event = RawEvent(
                    source="rss",
                    source_id=f"{cat}:{link[:100]}",
                    title=title,
                    url=link,
                    body=summary,
                    author=entry.get("author", ""),
                    content_type="article",
                    engagement={"category": cat},
                    hashtags=[t.get("term", "").lower() for t in entry.get("tags", [])[:5]],
                    published_at=parse_date(entry),
                    raw_json=raw,
                )

                r2_path = archive_event("rss", event.source_id, raw)
                stream_data = event.to_stream_dict()
                if r2_path:
                    stream_data["r2_path"] = r2_path
                redis_client.xadd("raw_events", stream_data)
                count += 1

    log.info(f"RSS: {count} events collected from {len(all_feeds)} feeds")
    return count
