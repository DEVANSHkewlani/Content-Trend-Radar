"""
Instagram Spider v3 — Dynamic Popular Tag Crawler.
Bypasses login walls by crawling public /popular/{tag}/ pages.
No hardcoded hashtags. Discovers search seeds from:
  1. Top active trends from the Postgres database (trend_scores/trend_clusters).
  2. Popular topic pills discovered on previously crawled popular pages.
  3. Fallback general topics.
"""
import asyncio
import os
import re
import hashlib
import time
from datetime import datetime, timezone

from playwright.async_api import async_playwright, TimeoutError as PlaywrightTimeout
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.instagram")

BASE_URL = "https://www.instagram.com"
VIEWPORT = {"width": 1366, "height": 768}
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0.0.0 Safari/537.36"
)
BROWSER_ARGS = [
    "--no-sandbox", "--disable-setuid-sandbox",
    "--disable-dev-shm-usage", "--disable-blink-features=AutomationControlled",
]

DEFAULT_REGION = "US"
MAX_TOPICS_PER_RUN = 5
MAX_REELS_TO_VISIT = 3

FALLBACK_SEEDS = ["reels", "trending", "creators", "viral", "marketing", "tech", "business", "design", "startup"]


def slugify(text_val: str) -> str:
    """Convert a trend label into an Instagram-friendly popular slug."""
    val = text_val.lower().strip()
    val = re.sub(r"[^a-z0-9\s-]", "", val)
    val = re.sub(r"[\s-]+", "-", val)
    return val


def extract_hashtags(text_val: str) -> list[str]:
    """Extract hashtags from text."""
    return list(set(re.findall(r"#(\w{2,30})", text_val.lower())))[:15]


def extract_creator_from_alt(alt: str) -> str:
    """Extract creator handle from image alt text (e.g. 'Photo by creator on ...')."""
    m = re.search(r"(?:Photo|Video|Image|Reel)\s+by\s+([a-zA-Z0-9._-]+)\s+on", alt, re.I)
    if m:
        return m.group(1).strip()
    return ""


def clean_caption_from_alt(alt: str) -> str:
    """Clean the alt text to extract caption or description."""
    # Check if there is text that says "..."
    m = re.search(r"text\s+that\s+says\s+[\"'](.*?)[\"']", alt, re.I)
    if m:
        return m.group(1).strip()
    # Otherwise strip the "Photo by ... on date. " prefix
    cleaned = re.sub(r"^(?:Photo|Video|Image|Reel)\s+by\s+[a-zA-Z0-9._-]+\s+on\s+[^.]+\.\s*", "", alt, flags=re.I)
    return cleaned.strip()


async def get_db_seeds() -> list[str]:
    """Query database for active trend labels from last 24h as seeds."""
    seeds = []
    db_url = os.environ.get("DATABASE_URL")
    if not db_url:
        return seeds
    try:
        clean_url = db_url.replace("postgresql+asyncpg://", "postgresql://")
        # Build engine programmatically
        engine = create_async_engine(db_url, pool_size=1, pool_pre_ping=True)
        AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
        
        async with AsyncSessionLocal() as session:
            # Try getting active trend scores
            result = await session.execute(text("""
                SELECT label FROM trend_scores 
                WHERE scored_at >= NOW() - INTERVAL '24 hours' 
                ORDER BY trend_score DESC 
                LIMIT 10
            """))
            seeds = [row[0] for row in result.fetchall() if row[0]]
            
            # Fallback to general active clusters
            if not seeds:
                result = await session.execute(text("""
                    SELECT label FROM trend_clusters 
                    WHERE is_active = true 
                    ORDER BY item_count DESC 
                    LIMIT 10
                """))
                seeds = [row[0] for row in result.fetchall() if row[0]]
                
        await engine.dispose()
    except Exception as e:
        log.warning(f"IG: Failed to read seeds from DB: {e}")
    return seeds


async def dismiss_modals(page):
    """Dismiss popup cookie banners or login prompts."""
    for selector in [
        'button:has-text("Not Now")',
        'button:has-text("Not now")',
        '[aria-label="Close"]',
        'button:has-text("Decline optional cookies")',
        'button:has-text("Allow essential and optional cookies")',
    ]:
        try:
            btn = await page.query_selector(selector)
            if btn and await btn.is_visible():
                await btn.click()
                await asyncio.sleep(0.5)
        except Exception:
            pass


async def extract_individual_reel(page, url: str) -> dict:
    """Visit individual Reel page to extract caption, creator, and audio metadata."""
    res = {
        "caption": "", "hashtags": [], "creator": "",
        "audio_name": "", "audio_id": "", "artist": "", "audio_url": ""
    }
    try:
        await page.goto(url, wait_until="domcontentloaded", timeout=12000)
        await asyncio.sleep(2)
        await dismiss_modals(page)

        # Creator handle
        creator_selectors = ['h2 a', 'a[href^="/"][role="link"]']
        for sel in creator_selectors:
            try:
                el = await page.query_selector(sel)
                if el:
                    text_val = (await el.inner_text() or "").strip()
                    if text_val and not text_val.lower().startswith("log"):
                        res["creator"] = text_val
                        break
            except Exception:
                continue

        # Caption
        caption_selectors = ['h1', 'span[dir="auto"]']
        for sel in caption_selectors:
            try:
                els = await page.query_selector_all(sel)
                for el in els:
                    text_val = (await el.inner_text() or "").strip()
                    if text_val and len(text_val) > 10 and not text_val.lower().startswith("log"):
                        res["caption"] = text_val[:500]
                        res["hashtags"] = extract_hashtags(text_val)
                        break
                if res["caption"]:
                    break
            except Exception:
                continue

        # Audio extraction
        try:
            audio_el = await page.query_selector('a[href*="/reels/audio/"]')
            if audio_el:
                audio_url = await audio_el.get_attribute("href") or ""
                if audio_url.startswith("/"):
                    audio_url = f"https://www.instagram.com{audio_url}"
                res["audio_url"] = audio_url
                
                # Extract ID
                m_id = re.search(r"/reels/audio/([^/?#]+)", audio_url)
                if m_id:
                    res["audio_id"] = m_id.group(1)
                
                audio_text = (await audio_el.inner_text() or "").strip()
                if audio_text:
                    if "·" in audio_text:
                        parts = [p.strip() for p in audio_text.split("·")]
                        res["artist"] = parts[0]
                        res["audio_name"] = parts[1]
                    else:
                        res["audio_name"] = audio_text
                        res["artist"] = "Unknown"
        except Exception as aud_e:
            log.debug(f"IG: Audio link search failed for {url}: {aud_e}")

    except Exception as e:
        log.debug(f"IG: Individual extraction failed for {url}: {e}")
    return res


async def scrape_instagram_audio_page(page, audio_url: str) -> dict:
    """Visit the audio page to extract use count and sample reels."""
    res = {"use_count": 0, "sample_urls": []}
    try:
        log.info(f"IG: Scraping audio page: {audio_url}")
        await page.goto(audio_url, wait_until="domcontentloaded", timeout=15000)
        await asyncio.sleep(3)
        await dismiss_modals(page)

        # Extract use count from page text
        page_text = await page.content() or ""
        m_use = re.search(r"([\d,.]+[\s]*[KMB]?)\s+(?:reels|posts|videos)", page_text, re.I)
        if m_use:
            raw_val = m_use.group(1)
            res["use_count"] = parse_use_count(raw_val)

        # Extract sample reels using it
        sample_reels = []
        links = await page.query_selector_all('a[href*="/reel/"]')
        for l in links:
            href = await l.get_attribute("href") or ""
            if "/reel/" in href:
                full_href = f"https://www.instagram.com{href}" if href.startswith("/") else href
                if full_href not in sample_reels:
                    sample_reels.append(full_href)
        res["sample_urls"] = sample_reels[:3]
    except Exception as e:
        log.error(f"IG: Audio page scrape failed for {audio_url}: {e}")
    return res


def parse_use_count(text_val: str) -> int:
    val = text_val.lower().replace(",", "").strip()
    if "m" in val:
        try: return int(float(val.replace("m", "")) * 1000000)
        except ValueError: pass
    if "k" in val:
        try: return int(float(val.replace("k", "")) * 1000)
        except ValueError: pass
    if "b" in val:
        try: return int(float(val.replace("b", "")) * 1000000000)
        except ValueError: pass
    try:
        return int(val)
    except ValueError:
        return 0


def track_audio(redis_client, audio_name: str, platform: str, sample_url: str, region: str):
    """Track a discovered audio in Redis sorted sets for the audio_tracker to aggregate."""
    if not audio_name or len(audio_name.strip()) < 3:
        return
    try:
        redis_client.zincrby(f"audio:{platform}:{region}", 1, audio_name.strip()[:200])
        redis_client.expire(f"audio:{platform}:{region}", 86400 * 7)
        if sample_url:
            redis_client.hset(f"audio_url:{platform}:{region}", audio_name.strip()[:200], sample_url[:500])
    except Exception as e:
        log.error(f"Audio track failed: {e}")



async def scrape_popular_tag(page, redis_client, topic: str) -> list[dict]:
    """Scrape the popular topic grid page and extract reels/posts plus related pills."""
    url = f"{BASE_URL}/popular/{topic}/"
    log.info(f"IG: Loading popular page: {url}")
    items = []
    
    try:
        await page.goto(url, wait_until="domcontentloaded", timeout=25000)
        await asyncio.sleep(4)
        await dismiss_modals(page)

        # ── 1. Discover new topic pills ──────────────────────────────────────
        discovered_pills = []
        all_links = await page.query_selector_all("a")
        for link in all_links:
            try:
                href = await link.get_attribute("href") or ""
                m = re.match(r"^/popular/([^/?]+)", href)
                if m:
                    new_tag = m.group(1).strip()
                    if new_tag and new_tag != topic:
                        discovered_pills.append(new_tag)
            except Exception:
                continue
        
        if discovered_pills:
            # Save discovered topic pills to Redis set
            try:
                redis_client.sadd("instagram_discovered_topics", *discovered_pills)
                redis_client.expire("instagram_discovered_topics", 86400 * 7)
                log.debug(f"IG: Discovered {len(discovered_pills)} topic pills on page '{topic}'")
            except Exception as re_err:
                log.warning(f"IG: Failed to save discovered pills to Redis: {re_err}")

        # ── 2. Collect Reels and Posts from grid ─────────────────────────────
        seen_ids = set()
        for link in all_links:
            try:
                href = await link.get_attribute("href") or ""
                if "/reel/" in href:
                    post_id = href.split("/reel/")[-1].split("?")[0].rstrip("/")
                    content_type = "reel"
                elif "/p/" in href:
                    post_id = href.split("/p/")[-1].split("?")[0].rstrip("/")
                    content_type = "post"
                else:
                    continue

                if not post_id or post_id in seen_ids:
                    continue
                seen_ids.add(post_id)

                # Extract preview caption and creator from img alt
                img = await link.query_selector("img")
                alt = (await img.get_attribute("alt") if img else "") or ""
                creator = extract_creator_from_alt(alt)
                caption = clean_caption_from_alt(alt)
                hashtags = extract_hashtags(caption or alt)

                items.append({
                    "post_id": post_id,
                    "url": f"{BASE_URL}{href}" if href.startswith("/") else href,
                    "content_type": content_type,
                    "creator": creator,
                    "caption": caption,
                    "alt_raw": alt,
                    "hashtags": hashtags,
                })
            except Exception:
                continue

    except PlaywrightTimeout:
        log.warning(f"IG: Timeout loading popular page '{topic}'")
    except Exception as e:
        log.error(f"IG: Popular page scrape failed for '{topic}': {e}")
        
    return items


async def run_instagram_spider(redis_client) -> int:
    """
    Instagram spider runner.
    Collects trending posts and reels without logging in by visiting popular topic feeds.
    """
    count = 0
    
    # ── Step 1: Resolve dynamic search seeds ─────────────────────────────────
    db_seeds = await get_db_seeds()
    db_slugs = [slugify(s) for s in db_seeds if s]
    
    redis_seeds = []
    try:
        # Fetch up to 10 seeds from Redis discovered topics
        redis_seeds = list(redis_client.spop("instagram_discovered_topics", 10))
    except Exception as re_err:
        log.warning(f"IG: Redis discovered topics pop failed: {re_err}")

    # Merge seeds (DB slugs first, then Redis, then fallback)
    seeds = []
    for s in db_slugs + redis_seeds + FALLBACK_SEEDS:
        if isinstance(s, bytes):
            s = s.decode("utf-8", errors="ignore")
        s_clean = slugify(s)
        if s_clean and s_clean not in seeds:
            seeds.append(s_clean)
            
    seeds = seeds[:MAX_TOPICS_PER_RUN]
    log.info(f"IG: Starting scrape with seeds: {seeds}")

    # ── Step 2: Playwright execution ─────────────────────────────────────────
    proxy_url = os.environ.get("PROXY_URL")
    launch_kwargs = {"headless": True, "args": BROWSER_ARGS}
    if proxy_url:
        launch_kwargs["proxy"] = {"server": proxy_url}
        log.info(f"IG: Using Playwright proxy: {proxy_url}")

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(**launch_kwargs)
        context = await browser.new_context(
            viewport=VIEWPORT, user_agent=USER_AGENT,
            locale="en-US", timezone_id="America/New_York",
        )
        await context.add_init_script(
            "Object.defineProperty(navigator,'webdriver',{get:()=>undefined});"
        )
        page = await context.new_page()

        for topic in seeds:
            items = await scrape_popular_tag(page, redis_client, topic)
            log.info(f"IG: Found {len(items)} items on popular '{topic}' page")

            # Always visit the first few Reels to extract details AND audio metadata!
            visit_count = 0
            for item in items:
                if visit_count < MAX_REELS_TO_VISIT:
                    log.info(f"IG: Visiting individual post: {item['url']}")
                    details = await extract_individual_reel(page, item["url"])
                    item["caption"] = details["caption"] or item["caption"]
                    item["creator"] = details["creator"] or item["creator"]
                    item["hashtags"] = details["hashtags"] or item["hashtags"]
                    
                    # Store audio if found
                    audio_name = details.get("audio_name")
                    audio_id = details.get("audio_id")
                    audio_url = details.get("audio_url")
                    artist = details.get("artist")
                    
                    if audio_name and audio_url:
                        log.info(f"IG: Found audio track: {audio_name} by {artist}")
                        audio_details = await scrape_instagram_audio_page(page, audio_url)
                        
                        sample_urls = audio_details["sample_urls"]
                        if item["url"] not in sample_urls:
                            sample_urls.append(item["url"])
                            
                        # Save/upsert to Redis
                        track_audio(redis_client, audio_name, "instagram", item["url"], DEFAULT_REGION)
                        
                        item["audio_name"] = audio_name
                        item["audio_id"] = audio_id
                        item["audio_artist"] = artist
                        item["audio_uses"] = audio_details["use_count"]
                        item["audio_samples"] = sample_urls
                    else:
                        item["audio_name"] = ""
                        item["audio_id"] = ""
                        item["audio_artist"] = ""
                        item["audio_uses"] = 0
                        item["audio_samples"] = []

                    visit_count += 1
                    await asyncio.sleep(2)

                # Prepare payload
                raw = {
                    "post_id": item["post_id"],
                    "url": item["url"],
                    "caption": item["caption"],
                    "creator": item["creator"],
                    "content_type": item["content_type"],
                    "hashtag_source": topic,
                    "alt_raw": item["alt_raw"],
                    "audio_name": item.get("audio_name", ""),
                    "audio_id": item.get("audio_id", ""),
                    "audio_artist": item.get("audio_artist", ""),
                    "audio_uses": item.get("audio_uses", 0),
                    "audio_samples": item.get("audio_samples", []),
                }

                event = RawEvent(
                    source="instagram",
                    source_id=f"ig_{item['post_id']}",
                    title=f"IG {item['content_type'].capitalize()}: {item['caption'][:80]}" if item["caption"] else f"Instagram {item['content_type']}",
                    url=item["url"],
                    body=item["caption"] or item["alt_raw"],
                    content_type=item["content_type"],
                    hashtags=item["hashtags"],
                    region=DEFAULT_REGION,
                    engagement={
                        "platform": "instagram",
                        "creator": item["creator"],
                        "audio_name": item.get("audio_name", ""),
                        "audio_id": item.get("audio_id", ""),
                        "artist": item.get("audio_artist", ""),
                        "audio_uses": item.get("audio_uses", 0),
                        "hashtag_source": topic,
                    },
                    published_at=datetime.now(timezone.utc),
                    raw_json=raw,
                )

                archive_event("instagram", event.source_id, raw)
                redis_client.xadd("raw_events", event.to_stream_dict())
                count += 1

            # Sleep between topic pages
            await asyncio.sleep(3)

        await context.close()
        browser_close_t = time.time()
        try:
            await browser.close()
        except Exception:
            pass

    log.info(f"Instagram: {count} posts/reels collected")
    return count
