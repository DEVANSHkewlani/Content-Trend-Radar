"""
GitHub Trending Spider — HTML scrape
Collects: trending repos (daily and weekly) by language
Interval: every 6 hours
Rate limit: 3s between pages (GitHub is strict)
Signal type: tech ecosystem trends, developer tool adoption
"""
import asyncio
from datetime import datetime, timezone

import httpx
from bs4 import BeautifulSoup

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.github")

BASE_URL = "https://github.com/trending"
# Collect trending across all languages + specific ones
LANGUAGES = ["", "python", "javascript", "typescript", "rust", "go"]
TIME_RANGES = ["daily", "weekly"]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; TrendRadar/1.0)",
    "Accept": "text/html,application/xhtml+xml",
    "Accept-Language": "en-US,en;q=0.9",
}


async def fetch_trending_page(
    client: httpx.AsyncClient, language: str, since: str
) -> list[dict]:
    """Scrape one GitHub trending page. Returns list of repo dicts."""
    params = {"since": since}
    url = f"{BASE_URL}/{language}" if language else BASE_URL

    try:
        r = await client.get(url, params=params, timeout=20)
        r.raise_for_status()
    except Exception as e:
        log.error(f"GitHub trending fetch failed: {url} — {e}")
        return []

    soup = BeautifulSoup(r.text, "lxml")
    repos = []

    for article in soup.select("article.Box-row"):
        try:
            # Repo name
            h2 = article.select_one("h2.h3 a")
            if not h2:
                continue
            full_name = h2.get("href", "").lstrip("/")
            if not full_name or "/" not in full_name:
                continue

            # Description
            desc_el = article.select_one("p.col-9")
            description = desc_el.get_text(strip=True) if desc_el else ""

            # Language
            lang_el = article.select_one("[itemprop='programmingLanguage']")
            lang = lang_el.get_text(strip=True) if lang_el else language or "unknown"

            # Stars
            stars_el = article.select_one("a[href$='/stargazers']")
            stars_text = stars_el.get_text(strip=True).replace(",", "") if stars_el else "0"
            try:
                stars = int(stars_text.replace("k", "000").replace(".", ""))
            except ValueError:
                stars = 0

            # Stars today/this week
            gained_el = article.select_one("span.d-inline-block.float-sm-right")
            gained = gained_el.get_text(strip=True) if gained_el else ""

            repos.append({
                "full_name": full_name,
                "description": description,
                "language": lang,
                "stars": stars,
                "gained": gained,
                "since": since,
                "url": f"https://github.com/{full_name}",
            })
        except Exception as e:
            log.error(f"GitHub: failed parsing repo article — {e}")
            continue

    return repos


async def run_github_spider(redis_client) -> int:
    count = 0

    async with httpx.AsyncClient(headers=HEADERS, follow_redirects=True) as client:
        for lang in LANGUAGES:
            for since in TIME_RANGES:
                repos = await fetch_trending_page(client, lang, since)
                for repo in repos:
                    source_id = f"gh_{repo['full_name'].replace('/', '_')}_{since}"

                    event = RawEvent(
                        source="github",
                        source_id=source_id,
                        title=repo["full_name"],
                        url=repo["url"],
                        body=repo["description"],
                        content_type="repo",
                        engagement={
                            "stars": repo["stars"],
                            "gained": repo["gained"],
                            "language": repo["language"],
                            "since": since,
                        },
                        published_at=datetime.now(timezone.utc),
                        raw_json=repo,
                    )

                    r2_path = archive_event("github", source_id, repo)
                    stream_data = event.to_stream_dict()
                    if r2_path:
                        stream_data["r2_path"] = r2_path
                    redis_client.xadd("raw_events", stream_data)
                    count += 1

                await asyncio.sleep(3)   # polite delay between pages

    log.info(f"GitHub: {count} repos collected")
    return count
