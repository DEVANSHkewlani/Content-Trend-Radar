"""
Google Trends Spider — RSS Feed based (stable, no API key needed).
Collects: daily trending searches per region via Google's public RSS feed.
Regions: US, IN, GB, CA, AU, DE, BR
Interval: every 120 minutes
Signal type: mainstream search interest — the broadest trend signal.

Previous implementation used pytrends (unofficial Python API) which broke
when Google deprecated the `realtime_trending_searches` endpoint (returns 404).
This version uses the stable Google Trends RSS feed at:
  https://trends.google.com/trending/rss?geo={COUNTRY_CODE}
"""
import asyncio
import hashlib
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.google_trends")

# Regions to collect — each returns ~10-20 trending topics
REGIONS = ["US", "IN", "GB", "CA", "AU", "DE", "BR"]
RSS_URL = "https://trends.google.com/trending/rss?geo={geo}"
REGION_DELAY = 1.5  # seconds between regions

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "application/rss+xml, application/xml, text/xml, */*",
    "Accept-Language": "en-US,en;q=0.9",
}

# Google Trends RSS namespace
NS = {"ht": "https://trends.google.com/trending/rss"}


def parse_traffic(traffic_str: str) -> int:
    """Parse traffic strings like '500+', '2,000+', '200K+' into integers."""
    if not traffic_str:
        return 0
    s = traffic_str.replace(",", "").replace("+", "").strip()
    try:
        if "K" in s or "k" in s:
            return int(float(s.replace("K", "").replace("k", "")) * 1_000)
        elif "M" in s or "m" in s:
            return int(float(s.replace("M", "").replace("m", "")) * 1_000_000)
        return int(s)
    except (ValueError, TypeError):
        return 0


def parse_rss_feed(xml_text: str, region: str) -> list[dict]:
    """Parse Google Trends RSS XML into a list of trend dicts."""
    trends = []
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError as e:
        log.error(f"Google Trends: XML parse error for {region}: {e}")
        return []

    for item in root.findall(".//item"):
        title = (item.findtext("title") or "").strip()
        if not title:
            continue

        # Approximate traffic volume
        traffic_str = item.findtext("ht:approx_traffic", "", NS)
        traffic = parse_traffic(traffic_str)

        # Link to Google Trends page for this topic
        link = (item.findtext("link") or "").strip()

        # Description / snippet
        description = (item.findtext("description") or "").strip()

        # Publication date
        pub_date = (item.findtext("pubDate") or "").strip()

        # Related news articles
        news_items = []
        for news in item.findall("ht:news_item", NS):
            news_title = (news.findtext("ht:news_item_title", "", NS) or "").strip()
            news_url = (news.findtext("ht:news_item_url", "", NS) or "").strip()
            news_source = (news.findtext("ht:news_item_source", "", NS) or "").strip()
            news_snippet = (news.findtext("ht:news_item_snippet", "", NS) or "").strip()
            if news_title:
                news_items.append({
                    "title": news_title,
                    "url": news_url,
                    "source": news_source,
                    "snippet": news_snippet,
                })

        # Picture URL (Google image for the trend)
        picture_url = (item.findtext("ht:picture", "", NS) or "").strip()

        trends.append({
            "title": title,
            "traffic": traffic,
            "traffic_str": traffic_str,
            "link": link,
            "description": description,
            "pub_date": pub_date,
            "region": region,
            "news_items": news_items,
            "picture_url": picture_url,
        })

    return trends


async def fetch_region(client: httpx.AsyncClient, region: str) -> list[dict]:
    """Fetch and parse trending searches for a single region."""
    url = RSS_URL.format(geo=region)
    try:
        r = await client.get(url, headers=HEADERS, timeout=15)
        r.raise_for_status()
        trends = parse_rss_feed(r.text, region)
        log.info(f"Google Trends RSS: {len(trends)} trends for {region}")
        return trends
    except httpx.HTTPStatusError as e:
        log.error(f"Google Trends RSS HTTP {e.response.status_code} for {region}")
    except httpx.TimeoutException:
        log.error(f"Google Trends RSS timeout for {region}")
    except Exception as e:
        log.error(f"Google Trends RSS failed for {region}: {type(e).__name__}: {e}")
    return []


async def run_google_trends_spider(redis_client) -> int:
    """
    Collect trending searches from Google Trends RSS feeds for all regions.
    Emits one RawEvent per trending topic, enriched with traffic volume
    and related news articles.
    """
    count = 0

    async with httpx.AsyncClient(follow_redirects=True) as client:
        for region in REGIONS:
            trends = await fetch_region(client, region)

            for trend in trends:
                title = trend["title"]
                # Stable source_id: hash of region + title
                id_hash = hashlib.md5(f"{region}:{title}".encode()).hexdigest()[:12]
                source_id = f"gt_{region}_{id_hash}"

                # Build body from news articles
                body_parts = []
                if trend.get("description"):
                    body_parts.append(trend["description"])
                for news in trend.get("news_items", [])[:3]:
                    snippet = news.get("snippet") or news.get("title", "")
                    source = news.get("source", "")
                    body_parts.append(f"[{source}] {snippet}" if source else snippet)
                body = "\n".join(body_parts)[:2000]

                # First news URL as the primary link, or fallback to trend link
                url = ""
                if trend.get("news_items"):
                    url = trend["news_items"][0].get("url", "")
                if not url:
                    url = trend.get("link", f"https://trends.google.com/trends/explore?q={title}&geo={region}")

                raw = {
                    **trend,
                    "collected_at": datetime.now(timezone.utc).isoformat(),
                }

                event = RawEvent(
                    source="google_trends",
                    source_id=source_id,
                    title=title,
                    url=url,
                    body=body,
                    region=region,
                    content_type="trend",
                    engagement={
                        "traffic": trend.get("traffic", 0),
                        "traffic_str": trend.get("traffic_str", ""),
                        "region": region,
                        "news_count": len(trend.get("news_items", [])),
                    },
                    published_at=datetime.now(timezone.utc),
                    raw_json=raw,
                )

                r2_path = archive_event("google_trends", source_id, raw)
                stream_data = event.to_stream_dict()
                if r2_path:
                    stream_data["r2_path"] = r2_path
                redis_client.xadd("raw_events", stream_data)
                count += 1

            await asyncio.sleep(REGION_DELAY)

    log.info(f"Google Trends: {count} trends collected across {len(REGIONS)} regions")
    return count
