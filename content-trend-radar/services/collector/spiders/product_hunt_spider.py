"""
Product Hunt Spider — public RSS feed
Collects: top daily product launches
Interval: every 4 hours
No API key needed.
Signal type: SaaS tools, AI products, productivity trends
"""
from datetime import datetime, timezone

import feedparser
import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.product_hunt")

PH_RSS = "https://www.producthunt.com/feed"
MAX_ITEMS = 30


async def run_product_hunt_spider(redis_client) -> int:
    count = 0

    try:
        async with httpx.AsyncClient(
            headers={"User-Agent": "TrendRadar/1.0"},
            follow_redirects=True,
        ) as client:
            r = await client.get(PH_RSS, timeout=20)
            r.raise_for_status()
            feed = feedparser.parse(r.text)
    except Exception as e:
        log.error(f"Product Hunt RSS fetch failed: {e}")
        return 0

    for entry in feed.entries[:MAX_ITEMS]:
        title = (entry.get("title") or "").strip()
        if not title:
            continue

        link = entry.get("link", "")
        summary = (entry.get("summary") or "").strip()[:500]

        # Extract categories/tags
        tags = [t.get("term", "").lower() for t in entry.get("tags", [])[:5]]

        import re
        summary_clean = re.sub(r"<[^>]+>", " ", summary).strip()

        raw = {
            "title": title, "link": link,
            "summary": summary_clean, "tags": tags,
            "author": entry.get("author", ""),
        }

        event = RawEvent(
            source="product_hunt",
            source_id=f"ph_{link[-60:].replace('/', '_')}",
            title=title,
            url=link,
            body=summary_clean,
            content_type="product",
            engagement={"tags": tags},
            hashtags=tags,
            published_at=(
                datetime(*entry.published_parsed[:6], tzinfo=timezone.utc)
                if entry.get("published_parsed") else datetime.now(timezone.utc)
            ),
            raw_json=raw,
        )

        r2_path = archive_event("product_hunt", event.source_id, raw)
        stream_data = event.to_stream_dict()
        if r2_path:
            stream_data["r2_path"] = r2_path
        redis_client.xadd("raw_events", stream_data)
        count += 1

    log.info(f"Product Hunt: {count} products collected")
    return count
