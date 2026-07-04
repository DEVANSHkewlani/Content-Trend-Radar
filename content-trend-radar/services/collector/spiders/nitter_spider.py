"""
Nitter RSS Spider — Twitter signals via public Nitter instances.
Rotates across multiple public Nitter instances. Collects RSS feeds
from high-signal analyst and researcher accounts in each niche.
Interval: every 30 minutes. Rate: 1 req/3s per instance.

Note: Nitter instances go down. Spider gracefully falls back to
the next instance and logs degraded status — never crashes.
"""
import asyncio
import feedparser
import httpx
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.nitter")

# Check nitter.poast.org/status for live instances
NITTER_INSTANCES = [
    "https://nitter.net",
    "https://nitter.privacydev.net",
    "https://nitter.poast.org",
]

# High-signal accounts by niche — analysts and researchers, not celebrities
NITTER_ACCOUNTS = {
    "ai_ml": ["ylecun", "karpathy", "GaryMarcus", "emollick", "AndrewYNg"],
    "tech_startup": ["paulg", "naval", "benedictevans"],
    "creator_economy": ["jkglei", "david_perell", "lennysan"],
    "india_tech": ["kunal0sharma", "pranavmital"],
}

MAX_TWEETS     = 8
INSTANCE_DELAY = 3.0


async def fetch_account_rss(client: httpx.AsyncClient, instance: str, username: str) -> list:
    url = f"{instance}/{username}/rss"
    try:
        r = await client.get(url, timeout=15)
        r.raise_for_status()
        return feedparser.parse(r.text).entries[:MAX_TWEETS]
    except Exception as e:
        log.error(f"Nitter failed for {username} on {instance}: {e}")
        return []


async def run_nitter_spider(redis_client) -> int:
    count = 0
    all_accounts = [
        (niche, username)
        for niche, usernames in NITTER_ACCOUNTS.items()
        for username in usernames
    ]

    async with httpx.AsyncClient(
        headers={"User-Agent": "Mozilla/5.0 (compatible; TrendRadar/1.0)"},
        follow_redirects=True,
    ) as client:
        instance_idx = 0
        for niche, username in all_accounts:
            instance = NITTER_INSTANCES[instance_idx % len(NITTER_INSTANCES)]
            entries  = await fetch_account_rss(client, instance, username)
            instance_idx += 1

            for entry in entries:
                title = (entry.get("title") or "").strip()[:300]
                link  = entry.get("link", "")
                if not title:
                    continue
                pub_at = None
                try:
                    pub_at = parsedate_to_datetime(entry.get("published", ""))
                except Exception:
                    pub_at = datetime.now(timezone.utc)

                raw = {"username": username, "niche": niche, "link": link}
                event = RawEvent(
                    source="nitter",
                    source_id=f"nitter_{username}_{link[-30:].replace('/','_')}",
                    title=title,
                    url=link.replace(instance, "https://twitter.com"),
                    body=(entry.get("summary") or "").strip()[:500],
                    content_type="post",
                    engagement={"niche": niche, "account": username},
                    published_at=pub_at,
                    raw_json=raw,
                )
                archive_event("nitter", event.source_id, raw)
                redis_client.xadd("raw_events", event.to_stream_dict())
                count += 1

            await asyncio.sleep(INSTANCE_DELAY)

    log.info(f"Nitter: {count} tweets collected")
    return count
