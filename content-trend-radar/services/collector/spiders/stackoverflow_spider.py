"""
Stack Overflow Spider — Stack Exchange API v2.3
Collects: hot questions by monitored tag
Interval: every 2 hours
Free: 10,000 req/day no auth, 300/day with API key
Signal type: developer tool adoption and tech ecosystem shifts.
"""
import asyncio
import os
from datetime import datetime, timezone

import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.stackoverflow")

STACK_API     = "https://api.stackexchange.com/2.3"
STACK_API_KEY = os.getenv("STACK_OVERFLOW_KEY", "")

TAGS_TO_MONITOR = [
    "llm", "langchain", "openai-api", "python", "react",
    "typescript", "rust", "kubernetes", "machine-learning",
    "pytorch", "fastapi", "htmx", "bun", "astro", "deno",
]


async def fetch_hot_questions(client: httpx.AsyncClient, tag: str, sort: str = "hot") -> list[dict]:
    params = {
        "site": "stackoverflow", "tagged": tag,
        "sort": sort, "pagesize": 10, "order": "desc",
    }
    if STACK_API_KEY:
        params["key"] = STACK_API_KEY
    try:
        r = await client.get(f"{STACK_API}/questions", params=params, timeout=15)
        r.raise_for_status()
        return r.json().get("items", [])
    except Exception as e:
        log.error(f"Stack Overflow failed for {tag}: {e}")
        return []


async def run_stackoverflow_spider(redis_client) -> int:
    count = 0
    async with httpx.AsyncClient(headers={"Accept": "application/json"}) as client:
        for tag in TAGS_TO_MONITOR:
            for q in await fetch_hot_questions(client, tag):
                title  = q.get("title", "").strip()
                q_id   = str(q.get("question_id", ""))
                if not title or not q_id:
                    continue
                raw = {
                    "question_id": q_id, "title": title,
                    "score": q.get("score", 0),
                    "views": q.get("view_count", 0),
                    "answers": q.get("answer_count", 0),
                    "link": q.get("link", ""),
                    "tags": q.get("tags", []),
                    "monitored_tag": tag,
                }
                event = RawEvent(
                    source="stackoverflow",
                    source_id=f"so_{q_id}",
                    title=title,
                    url=q.get("link", ""),
                    content_type="post",
                    hashtags=q.get("tags", []),
                    engagement={
                        "score": q.get("score", 0),
                        "views": q.get("view_count", 0),
                        "answers": q.get("answer_count", 0),
                        "monitored_tag": tag,
                    },
                    published_at=datetime.fromtimestamp(
                        q.get("creation_date", 0), tz=timezone.utc
                    ) if q.get("creation_date") else datetime.now(timezone.utc),
                    raw_json=raw,
                )
                archive_event("stackoverflow", event.source_id, raw)
                redis_client.xadd("raw_events", event.to_stream_dict())
                count += 1
            await asyncio.sleep(0.5)

    log.info(f"Stack Overflow: {count} questions collected")
    return count
