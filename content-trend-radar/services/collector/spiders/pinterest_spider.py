"""
Pinterest Trends Spider — official Pinterest API v5
Collects: trending topics by category (home_decor, fashion, food_drink, etc.)
Interval: daily (Pinterest Trends is daily granularity)
Free tier: 1000 API calls/month — well within budget.
Signal type: lifestyle, visual content format trends.
"""
import asyncio
import os
from datetime import datetime, timezone

import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.pinterest")

PINTEREST_API  = "https://api.pinterest.com/v5"
ACCESS_TOKEN   = os.getenv("PINTEREST_ACCESS_TOKEN", "")

CATEGORIES = [
    "home_decor", "fashion", "food_drink", "beauty", "art",
    "diy_crafts", "travel", "fitness", "weddings", "animals",
]


async def fetch_trending_topics(client: httpx.AsyncClient, category: str) -> list[dict]:
    try:
        r = await client.get(
            f"{PINTEREST_API}/trends/topics",
            params={"category": category, "limit": 20},
            headers={"Authorization": f"Bearer {ACCESS_TOKEN}"},
            timeout=15,
        )
        r.raise_for_status()
        return r.json().get("items", [])
    except Exception as e:
        log.error(f"Pinterest API failed for {category}: {e}")
        return []


async def run_pinterest_spider(redis_client) -> int:
    if not ACCESS_TOKEN:
        log.warning("PINTEREST_ACCESS_TOKEN not set — skipping Pinterest spider")
        return 0

    count = 0
    async with httpx.AsyncClient(follow_redirects=True) as client:
        for category in CATEGORIES:
            for topic in await fetch_trending_topics(client, category):
                name     = topic.get("name", "").strip()
                trend_vol = topic.get("trend_volume", 0)
                if not name:
                    continue
                raw = {"name": name, "category": category, "trend_volume": trend_vol}
                event = RawEvent(
                    source="pinterest",
                    source_id=f"pin_{category}_{name[:40].replace(' ','_')}",
                    title=name,
                    url=f"https://pinterest.com/search/pins/?q={name.replace(' ','+')}",
                    content_type="trend",
                    engagement={"trend_volume": trend_vol, "category": category},
                    published_at=datetime.now(timezone.utc),
                    raw_json=raw,
                )
                archive_event("pinterest", event.source_id, raw)
                redis_client.xadd("raw_events", event.to_stream_dict())
                count += 1
            await asyncio.sleep(1)

    log.info(f"Pinterest: {count} trends collected")
    return count
