"""
Wikipedia Pageviews Spider — Wikimedia REST API
Collects: most-viewed articles for the past day (by region)
Interval: daily (runs at 02:00 UTC after yesterday's stats are available)
No auth required.
Signal type: mainstream cultural interest, news event validation
"""
import asyncio
from datetime import datetime, timedelta, timezone

import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.wikipedia")

WP_API = "https://wikimedia.org/api/rest_v1/metrics/pageviews/top/{project}/all-access/{year}/{month:02d}/{day:02d}"

PROJECTS = [
    "en.wikipedia",    # English — global signal
    "hi.wikipedia",    # Hindi — India signal
    "de.wikipedia",    # German
    "pt.wikipedia",    # Portuguese/Brazil
]

MAX_ARTICLES = 50      # top 50 per project


async def fetch_top_articles(client: httpx.AsyncClient, project: str, date: datetime) -> list[dict]:
    url = WP_API.format(
        project=project,
        year=date.year,
        month=date.month,
        day=date.day,
    )
    try:
        r = await client.get(url, timeout=15)
        r.raise_for_status()
        data = r.json()
        articles = data.get("items", [{}])[0].get("articles", [])
        return articles[:MAX_ARTICLES]
    except Exception as e:
        log.error(f"Wikipedia pageviews failed for {project}: {e}")
        return []


async def run_wikipedia_spider(redis_client) -> int:
    count = 0
    yesterday = datetime.now(timezone.utc) - timedelta(days=1)

    async with httpx.AsyncClient(
        headers={"User-Agent": "TrendRadar/1.0"},
        follow_redirects=True,
    ) as client:
        for project in PROJECTS:
            articles = await fetch_top_articles(client, project, yesterday)
            lang = project.split(".")[0]   # 'en', 'hi', 'de', 'pt'
            region_map = {"en": "US", "hi": "IN", "de": "DE", "pt": "BR"}
            region = region_map.get(lang, "")

            for article in articles:
                title = (article.get("article") or "").replace("_", " ").strip()
                if not title or title in ("Main_Page", "Special:Search", "-"):
                    continue

                rank = article.get("rank", 0)
                views = article.get("views", 0)
                source_id = f"wp_{lang}_{yesterday.strftime('%Y%m%d')}_{title[:50].replace(' ','_')}"

                raw = {
                    "title": title, "rank": rank, "views": views,
                    "project": project, "language": lang, "date": yesterday.isoformat(),
                }

                event = RawEvent(
                    source="wikipedia",
                    source_id=source_id,
                    title=title,
                    url=f"https://{project}.org/wiki/{title.replace(' ', '_')}",
                    language=lang,
                    region=region,
                    content_type="article",
                    engagement={"views": views, "rank": rank, "project": project},
                    published_at=yesterday,
                    raw_json=raw,
                )

                r2_path = archive_event("wikipedia", source_id, raw)
                stream_data = event.to_stream_dict()
                if r2_path:
                    stream_data["r2_path"] = r2_path
                redis_client.xadd("raw_events", stream_data)
                count += 1

            await asyncio.sleep(1)

    log.info(f"Wikipedia: {count} articles collected")
    return count
