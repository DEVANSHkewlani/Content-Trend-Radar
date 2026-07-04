"""
ArXiv Spider — official free REST API
Collects: latest AI/ML papers (cs.AI, cs.LG, cs.CV, stat.ML, cs.CL)
Interval: every 6 hours
Rate limit: 3s between requests (ArXiv TOS)
Signal type: early academic → mainstream trend indicator
  Academic paper → blog post → Twitter thread → YouTube explainer = 2–6 week lag
"""
import asyncio
from datetime import datetime, timezone
import xml.etree.ElementTree as ET

import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.arxiv")

ARXIV_API = "https://export.arxiv.org/api/query"
CATEGORIES = ["cs.AI", "cs.LG", "cs.CV", "stat.ML", "cs.CL", "cs.NE"]
MAX_RESULTS_PER_CAT = 15
NS = {"atom": "http://www.w3.org/2005/Atom"}


async def fetch_arxiv_category(
    client: httpx.AsyncClient, category: str
) -> list[dict]:
    """Fetch latest papers for one ArXiv category."""
    params = {
        "search_query": f"cat:{category}",
        "start": 0,
        "max_results": MAX_RESULTS_PER_CAT,
        "sortBy": "submittedDate",
        "sortOrder": "descending",
    }
    try:
        r = await client.get(ARXIV_API, params=params, timeout=20)
        r.raise_for_status()
    except Exception as e:
        log.error(f"ArXiv fetch failed for {category}: {e}")
        return []

    papers = []
    try:
        root = ET.fromstring(r.text)
        for entry in root.findall("atom:entry", NS):
            arxiv_id = (entry.findtext("atom:id", "", NS) or "").split("/abs/")[-1].strip()
            title = (entry.findtext("atom:title", "", NS) or "").replace("\n", " ").strip()
            summary = (entry.findtext("atom:summary", "", NS) or "").replace("\n", " ").strip()[:600]
            published = entry.findtext("atom:published", "", NS)
            authors = [
                a.findtext("atom:name", "", NS)
                for a in entry.findall("atom:author", NS)
            ][:5]

            if not arxiv_id or not title:
                continue

            papers.append({
                "arxiv_id": arxiv_id,
                "title": title,
                "summary": summary,
                "published": published,
                "authors": authors,
                "category": category,
                "url": f"https://arxiv.org/abs/{arxiv_id}",
            })
    except ET.ParseError as e:
        log.error(f"ArXiv XML parse error for {category}: {e}")

    return papers


async def run_arxiv_spider(redis_client) -> int:
    count = 0

    async with httpx.AsyncClient(
        headers={"User-Agent": "TrendRadar/1.0 (Academic Research)"},
        follow_redirects=True,
    ) as client:
        for category in CATEGORIES:
            papers = await fetch_arxiv_category(client, category)
            for paper in papers:
                event = RawEvent(
                    source="arxiv",
                    source_id=paper["arxiv_id"].replace("/", "_"),
                    title=paper["title"],
                    url=paper["url"],
                    body=paper["summary"],
                    content_type="paper",
                    engagement={"category": category, "authors": len(paper["authors"])},
                    published_at=(
                        datetime.fromisoformat(paper["published"].replace("Z", "+00:00"))
                        if paper.get("published") else datetime.now(timezone.utc)
                    ),
                    raw_json=paper,
                )

                r2_path = archive_event("arxiv", event.source_id, paper)
                stream_data = event.to_stream_dict()
                if r2_path:
                    stream_data["r2_path"] = r2_path
                redis_client.xadd("raw_events", stream_data)
                count += 1

            await asyncio.sleep(3)   # ArXiv TOS: 3s between requests

    log.info(f"ArXiv: {count} papers collected")
    return count
