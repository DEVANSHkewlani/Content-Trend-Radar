"""
HackerNews Spider — Firebase JSON API
Collects: top stories, new stories, Ask HN
Interval: every 30 minutes
Rate limit: none required (Firebase CDN handles it)
Signal type: tech, AI, startup trends
"""
from __future__ import annotations
import asyncio
from datetime import datetime, timezone

import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.hackernews")

HN_BASE = "https://hacker-news.firebaseio.com/v0"
FEEDS = ["topstories", "newstories", "askstories"]
ITEMS_PER_FEED = 30          # top N from each feed
MAX_CONCURRENT = 10          # concurrent item fetches


async def fetch_json(client: httpx.AsyncClient, url: str) -> dict | list | None:
    """Fetch JSON with timeout. Returns None on any error."""
    try:
        r = await client.get(url, timeout=10)
        r.raise_for_status()
        return r.json()
    except Exception as e:
        log.error(f"HN fetch failed: {url} — {e}")
        return None


async def fetch_item(client: httpx.AsyncClient, item_id: int) -> dict | None:
    return await fetch_json(client, f"{HN_BASE}/item/{item_id}.json")


async def run_hackernews_spider(redis_client) -> int:
    count = 0
    seen_ids: set[int] = set()   # deduplicate across feeds in this run

    async with httpx.AsyncClient(
        headers={"User-Agent": "TrendRadar/1.0"},
        follow_redirects=True,
    ) as client:
        for feed in FEEDS:
            ids = await fetch_json(client, f"{HN_BASE}/{feed}.json")
            if not ids or not isinstance(ids, list):
                continue

            # Fetch top N items concurrently (bounded semaphore)
            sem = asyncio.Semaphore(MAX_CONCURRENT)
            top_ids = [i for i in ids[:ITEMS_PER_FEED] if i not in seen_ids]
            seen_ids.update(top_ids)

            async def fetch_bounded(item_id):
                async with sem:
                    return await fetch_item(client, item_id)

            items = await asyncio.gather(*[fetch_bounded(i) for i in top_ids])

            for item in items:
                if not item or item.get("type") not in ("story", "ask"):
                    continue
                if not item.get("title"):
                    continue

                score = item.get("score", 0)
                comments = item.get("descendants", 0)

                event = RawEvent(
                    source="hackernews",
                    source_id=str(item["id"]),
                    title=item["title"],
                    url=item.get("url", f"https://news.ycombinator.com/item?id={item['id']}"),
                    body=item.get("text", "")[:1000],
                    author=item.get("by", ""),
                    content_type="post",
                    engagement={"score": score, "comments": comments},
                    published_at=datetime.fromtimestamp(
                        item.get("time", 0), tz=timezone.utc
                    ) if item.get("time") else None,
                    raw_json=item,
                )

                # Archive to R2 first
                r2_path = archive_event("hackernews", event.source_id, item)

                # Push to Redis Stream
                stream_data = event.to_stream_dict()
                if r2_path:
                    stream_data["r2_path"] = r2_path
                redis_client.xadd("raw_events", stream_data)
                count += 1

    log.info(f"HackerNews: {count} events collected")
    return count
