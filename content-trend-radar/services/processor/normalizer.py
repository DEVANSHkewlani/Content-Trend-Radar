"""
Percentile-based engagement normalizer.

Each source has different engagement scales:
  - Reddit: upvotes (10 = low, 10000 = very high)
  - HackerNews: points (50 = decent, 500 = front page)
  - YouTube: views (1000 = small, 1M = viral)
  - Google Trends: traffic string ('1K+', '100K+', etc.)
  - GitHub: stars (10 = interesting, 5000 = trending)

We normalize to 0–1000 within each source using log scaling.
"""
import math

# Phase 1: log-scale normalization with source-specific max estimates
SOURCE_MAX_ENGAGEMENT = {
    "hackernews":    {"score": 1000,    "comments": 500},
    "reddit":        {"score": 50000,   "comments": 2000},
    "youtube_rss":   {"views": 5000000},
    "google_trends": {"traffic": 1000000},
    "github":        {"stars": 10000,   "gained": 500},
    "product_hunt":  {"votes": 2000},
    "rss":           {"shares": 1000},
    "arxiv":         {"authors": 20},
    "wikipedia":     {"views": 500000},
}


def parse_traffic_string(traffic: str) -> int:
    """Convert Google Trends traffic string to int. '100K+' → 100000."""
    if not traffic:
        return 0
    traffic = str(traffic).replace("+", "").replace(",", "").strip().upper()
    multipliers = {"K": 1000, "M": 1000000, "B": 1000000000}
    for suffix, mult in multipliers.items():
        if traffic.endswith(suffix):
            try:
                return int(float(traffic[:-1]) * mult)
            except ValueError:
                return 0
    try:
        return int(traffic)
    except ValueError:
        return 0


def extract_primary_engagement(source: str, engagement: dict) -> int:
    """Get the single most meaningful engagement number for a source."""
    if not engagement:
        return 0
    if source == "hackernews":
        return engagement.get("score", 0)
    if source == "reddit":
        score = engagement.get("score", 0)
        comments = engagement.get("comments", 0)
        feed_type = engagement.get("feed_type", "hot")
        return score + (comments * 3 if feed_type == "rising" else comments)
    if source == "youtube_rss":
        return engagement.get("views", 0)
    if source == "google_trends":
        traffic = engagement.get("traffic", "0")
        return parse_traffic_string(str(traffic))
    if source == "github":
        return engagement.get("stars", 0) or engagement.get("gained", 0)
    if source == "product_hunt":
        return engagement.get("votes", 0)
    if source == "wikipedia":
        return engagement.get("views", 0)
    if source == "arxiv":
        authors = engagement.get("authors", [])
        if isinstance(authors, list):
            return len(authors) * 100
        try:
            return int(authors) * 100
        except (ValueError, TypeError):
            return 0
    return 0


def normalize_engagement(source: str, engagement: dict) -> int:
    """
    Returns 0–1000 normalized score.
    Uses log scaling in Phase 1.
    """
    raw = extract_primary_engagement(source, engagement)
    if raw <= 0:
        return 0

    # Log-scale: log10(raw) / log10(max) * 1000
    source_max = SOURCE_MAX_ENGAGEMENT.get(source, {})
    if not source_max:
        # Unknown source: use generic log scale
        return min(int(math.log10(raw + 1) * 100), 1000)

    max_val = max(source_max.values())
    if max_val <= 0:
        return 0

    score = math.log10(raw + 1) / math.log10(max_val + 1) * 1000
    return min(int(score), 1000)
