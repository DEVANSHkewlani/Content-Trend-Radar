"""
RawEvent — the universal output contract for every spider.

Every spider produces exactly one RawEvent per item collected.
The Pydantic model validates the data, generates the content_hash,
and serializes to the Redis Stream dict format.
"""
from __future__ import annotations
import hashlib
import json
from datetime import datetime
from typing import Any

from pydantic import BaseModel, field_validator


class RawEvent(BaseModel):
    source: str                         # e.g. 'hackernews', 'reddit', 'rss'
    source_id: str                      # unique ID within the source
    title: str
    url: str = ""
    body: str = ""
    author: str = ""
    language: str = "en"               # ISO 639-1; 'en' default, override if known
    region: str = ""                   # ISO 3166-1 alpha-2; 'US', 'IN', etc.
    content_type: str = "article"      # 'article'|'short'|'reel'|'post'|'paper'
    engagement: dict[str, Any] = {}    # raw engagement numbers from source
    hashtags: list[str] = []
    published_at: datetime | None = None
    raw_json: dict[str, Any] = {}      # original API/scrape response, archived as-is

    @field_validator("title")
    @classmethod
    def title_not_empty(cls, v: str) -> str:
        if not v or not v.strip():
            raise ValueError("title cannot be empty")
        return v.strip()[:500]         # truncate to 500 chars

    @property
    def content_hash(self) -> str:
        """SHA-256 of source+source_id. Used for deduplication."""
        raw = f"{self.source}:{self.source_id}"
        return hashlib.sha256(raw.encode()).hexdigest()

    def to_stream_dict(self) -> dict[str, str]:
        """
        Serialize to flat string dict for Redis XADD.
        Redis Streams only accept string values.
        """
        return {
            "source":       self.source,
            "source_id":    self.source_id,
            "title":        self.title,
            "url":          self.url,
            "body":         self.body[:2000],   # truncate body in stream; full in R2
            "author":       self.author,
            "language":     self.language,
            "region":       self.region,
            "content_type": self.content_type,
            "engagement":   json.dumps(self.engagement),
            "hashtags":     json.dumps(self.hashtags),
            "published_at": self.published_at.isoformat() if self.published_at else "",
            "content_hash": self.content_hash,
            "raw_json":     json.dumps(self.raw_json)[:8000],  # cap at 8KB in stream
        }

    @classmethod
    def from_stream_dict(cls, d: dict[str, str]) -> "RawEvent":
        """Deserialize from Redis Stream consumer group message."""
        return cls(
            source=d["source"],
            source_id=d["source_id"],
            title=d["title"],
            url=d.get("url", ""),
            body=d.get("body", ""),
            author=d.get("author", ""),
            language=d.get("language", "en"),
            region=d.get("region", ""),
            content_type=d.get("content_type", "article"),
            engagement=json.loads(d.get("engagement", "{}")),
            hashtags=json.loads(d.get("hashtags", "[]")),
            published_at=datetime.fromisoformat(d["published_at"]) if d.get("published_at") else None,
            raw_json=json.loads(d.get("raw_json", "{}")),
        )
