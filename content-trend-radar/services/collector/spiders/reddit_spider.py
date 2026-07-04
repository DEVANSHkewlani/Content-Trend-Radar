"""
Reddit Spider — PRAW OAuth
Collects: hot + rising posts from 50+ subreddits
Interval: every 10 minutes
Rate limit: 60 req/min (PRAW enforces this automatically)
Signal type: community-driven cultural and niche trends
"""
import os
from datetime import datetime, timezone

import praw

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.reddit")

# Subreddits to monitor — expand this list as you learn what matters for your users
SUBREDDITS = [
    # Tech & AI
    "technology", "artificial", "MachineLearning", "LocalLLaMA", "OpenAI",
    "ChatGPT", "programming", "webdev", "learnprogramming",
    # Business & Finance
    "entrepreneur", "startups", "smallbusiness", "investing", "stocks",
    "personalfinance", "FinancialIndependence",
    # Creator & Marketing
    "content_marketing", "SEO", "socialmedia", "marketing", "YoutubeCreators",
    "TikTokCreators", "Instagram",
    # Culture & Trends
    "OutOfTheLoop", "TrueOffMyChest", "NoStupidQuestions",
    "explainlikeimfive", "todayilearned", "worldnews", "news",
    # India-specific (adjust for your market)
    "india", "IndiaInvestments", "developersIndia", "indianstartups",
]

POSTS_PER_SUB = 5       # top 5 hot + top 5 rising per subreddit per run
MIN_SCORE = 10          # ignore posts with fewer than 10 upvotes


def get_reddit() -> praw.Reddit:
    return praw.Reddit(
        client_id=os.environ["REDDIT_CLIENT_ID"],
        client_secret=os.environ["REDDIT_CLIENT_SECRET"],
        user_agent=os.environ.get("REDDIT_USER_AGENT", "TrendRadar/1.0"),
    )


async def run_reddit_spider(redis_client) -> int:
    """
    Note: PRAW is synchronous. We run it in the event loop directly since
    the IO is bounded and PRAW has its own rate-limit sleep built in.
    For Phase 2+, wrap in asyncio.to_thread() if it blocks too long.
    """
    count = 0
    reddit = get_reddit()

    for sub_name in SUBREDDITS:
        for feed_type in ("hot", "rising"):
            try:
                subreddit = reddit.subreddit(sub_name)
                feed = subreddit.hot(limit=POSTS_PER_SUB) if feed_type == "hot" \
                       else subreddit.rising(limit=POSTS_PER_SUB)

                for post in feed:
                    if post.score < MIN_SCORE:
                        continue
                    if post.stickied:   # skip mod announcements
                        continue

                    # Extract hashtags from flair and title
                    hashtags = []
                    if post.link_flair_text:
                        hashtags.append(post.link_flair_text.lower().replace(" ", ""))

                    raw = {
                        "id": post.id, "title": post.title,
                        "url": post.url, "selftext": post.selftext[:500],
                        "score": post.score, "num_comments": post.num_comments,
                        "subreddit": sub_name, "feed_type": feed_type,
                        "author": str(post.author) if post.author else "",
                        "created_utc": post.created_utc,
                        "is_self": post.is_self,
                        "upvote_ratio": post.upvote_ratio,
                    }

                    event = RawEvent(
                        source="reddit",
                        source_id=post.id,
                        title=post.title,
                        url=f"https://reddit.com{post.permalink}",
                        body=post.selftext[:500],
                        author=str(post.author) if post.author else "",
                        content_type="post",
                        engagement={
                            "score": post.score,
                            "comments": post.num_comments,
                            "upvote_ratio": post.upvote_ratio,
                            "feed_type": feed_type,
                            "subreddit": sub_name,
                        },
                        hashtags=hashtags,
                        published_at=datetime.fromtimestamp(
                            post.created_utc, tz=timezone.utc
                        ),
                        raw_json=raw,
                    )

                    r2_path = archive_event("reddit", event.source_id, raw)
                    stream_data = event.to_stream_dict()
                    if r2_path:
                        stream_data["r2_path"] = r2_path
                    redis_client.xadd("raw_events", stream_data)
                    count += 1

            except Exception as e:
                log.error(f"Reddit spider failed for r/{sub_name} ({feed_type}): {e}")
                continue  # always continue to next subreddit

    log.info(f"Reddit: {count} events collected")
    return count
