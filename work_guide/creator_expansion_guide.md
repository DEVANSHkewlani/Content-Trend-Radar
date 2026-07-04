# Creator Trend Radar — Complete Expansion Guide
## From Developer Data Pipeline → Creator Intelligence Platform

---

## When to Use This Guide

> **Start here AFTER Phase 1 Part 2 is complete and working** — meaning your
> Processor is writing to Neon, the Scorer is producing trend scores, the FastAPI
> is running, and you can see a live leaderboard in the dashboard.
>
> This guide covers what to add next to make the product genuinely useful for
> creators, marketers, and social media managers — not just developers.

---

## The Problem With the Current Setup

The Phase 1 pipeline collects from HackerNews, GitHub, ArXiv, RSS feeds, and Google
Trends. These are **tech and developer-heavy** sources. A creator looking for:

- What dance is trending on Instagram right now?
- Which audio is blowing up on TikTok?
- What style or aesthetic is going viral on Pinterest?
- What hook format are creators using on Reels?

...will find almost nothing useful in those sources. The pipeline architecture is correct,
but the **data sources and the dashboard** need a creator-focused upgrade.

---

## Overview: What We Are Adding

```
PHASE 1 (current)          PHASE 1.5 (this guide)          PHASE 2 (later)
─────────────────          ──────────────────────          ───────────────
HackerNews                 + Instagram Reels Explore        SBERT Embeddings
GitHub Trending            + TikTok Discover                HDBSCAN Clustering
RSS Feeds                  + YouTube Shorts                 GPT-4o-mini Labels
YouTube RSS                + Pinterest Trends               Instagram Graph API
ArXiv                      + Spotify Viral Charts           Scheduled Reports
Wikipedia                  + Twitter/X Trending
Product Hunt               + Audio Trend Tracker
Google Trends              + Category Auto-Tagger
                           + Creator Dashboard UI
```

---

## Part 1: Expanded Data Sources

### 1.1 What To Add and Why

| Source | What It Gives You | Signal Type | Scraping Method |
|--------|-------------------|-------------|-----------------|
| **Instagram Explore** | Trending Reels, hashtags, audio IDs | Visual culture, viral formats | Playwright (headless browser) |
| **TikTok Discover** | Trending challenges, sounds, hashtags | Fastest-moving viral signals | Playwright (headless browser) |
| **YouTube Shorts** | Trending shorts, audio, hooks | Cross-platform spread indicator | YouTube Data API v3 (free) |
| **Pinterest Trends** | Visual aesthetics, design, style | 3-6 week leading indicator for IG | trends.pinterest.com (public JSON) |
| **Spotify Viral Charts** | Trending songs by country | Audio trend source of truth | Spotify Web API (free) |
| **Twitter/X Trending** | Topic spikes, cultural moments | Real-time mainstream signal | nitter.net (public RSS) |
| **Tumblr Trending** | Niche, early-stage aesthetic trends | Early signal for Gen Z trends | Tumblr API (free) |
| **Reddit r/TikTokTrends** | Curated viral TikTok roundups | Confirmed viral content | PRAW (with API key) |
| **Behance / Dribbble** | Design trends | Creative & design category | feedparser (RSS) |

---

### 1.2 How to Add Each Source

Each new source follows the **same 4-step spider pattern** already established:

```
Step 1: Fetch raw content (HTTP, Playwright, or API)
Step 2: Create a RawEvent() from shared.models.event
Step 3: archive_event() → MinIO
Step 4: redis_client.xadd("raw_events", stream_data)
```

The only thing that changes per spider is Step 1 (the fetching method).

---

### 1.3 Instagram Reels Explore Spider

**Method:** Playwright headless browser (Instagram blocks httpx immediately).

**What to collect:**
- Top 30 reels from Explore page
- Hashtags used in each reel
- Audio name and use count if visible
- Like, comment, view counts

**File:** `services/collector/spiders/instagram_spider.py`

**Schedule:** Every 60 minutes

**Key data in engagement dict:**
```python
engagement = {
    "views": 1_200_000,
    "likes": 45_000,
    "comments": 3_200,
    "audio_name": "Espresso - Sabrina Carpenter",
    "audio_uses": 2_400_000,
}
```

**Library needed:**
```
playwright==1.44.0
```

**Install browser:**
```bash
playwright install chromium
```

> [!WARNING]
> Instagram's ToS prohibits automated scraping. For a production product, use
> the official Instagram Graph API with a Creator account and Meta App approval.
> For development and testing, Playwright is acceptable.

---

### 1.4 TikTok Discover Spider

**Method:** Playwright (TikTok also blocks httpx).

**What to collect:**
- Trending challenges (name, video count, week-over-week growth)
- Trending sounds (audio name, artist, use count, 7-day growth)
- Trending hashtags with post counts

**File:** `services/collector/spiders/tiktok_spider.py`

**Schedule:** Every 30 minutes (TikTok trends move extremely fast)

**Key data in engagement dict:**
```python
engagement = {
    "video_count": 5_400_000,
    "view_count": 8_200_000_000,
    "audio_name": "original sound - @username",
    "audio_uses": 890_000,
    "challenge_name": "BookTok",
    "weekly_growth_pct": 340,
}
```

---

### 1.5 YouTube Shorts Spider (via Data API)

**Method:** YouTube Data API v3 (free, 10,000 units/day quota).

**What to collect:**
- Top 50 Shorts from trending page by category
- View count, like count, comment count
- Audio/music track name if listed
- Description hashtags

**File:** `services/collector/spiders/youtube_shorts_spider.py`

**Schedule:** Every 60 minutes

**API key needed in .env:**
```env
YOUTUBE_API_KEY=your_key_here
```

---

### 1.6 Pinterest Trends Spider

**Method:** Public JSON endpoint (no auth needed).

**URL:** `https://trends.pinterest.com/api/v1/widget/trends?country=US`

**What to collect:**
- Top 50 weekly trending search terms
- Category (food, fashion, home, travel, beauty, tech)
- Week-over-week search volume growth %

**File:** `services/collector/spiders/pinterest_spider.py`

**Schedule:** Every 360 minutes (Pinterest trends move slowly — weekly patterns)

> [!TIP]
> Pinterest trends are a **3-6 week leading indicator** for Instagram aesthetics.
> What spikes on Pinterest today usually appears as Instagram Reels content within
> 4-6 weeks. This is extremely valuable for planning content calendars.

---

### 1.7 Spotify Viral Charts Spider

**Method:** Spotify Web API (free developer account).

**What to collect:**
- Top 50 viral songs per country
- Track name, artist, streams today vs. yesterday (delta = velocity)

**File:** `services/collector/spiders/spotify_spider.py`

**Schedule:** Every 360 minutes (charts update daily)

**API keys needed in .env:**
```env
SPOTIFY_CLIENT_ID=your_id
SPOTIFY_CLIENT_SECRET=your_secret
```

---

### 1.8 Twitter/X Trending via Nitter

**Method:** Parse nitter.net RSS (public Twitter frontend with RSS feeds).

**What to collect:**
- Trending hashtags mentioned in the last 1 hour
- Tweet text, retweet count, like count

**File:** `services/collector/spiders/twitter_spider.py`

**Schedule:** Every 15 minutes (Twitter trends are the fastest-moving signal)

---

## Part 2: Audio Trend Tracking Architecture

### 2.1 The Audio Trends Table

Add this to Neon DB (run in the SQL Editor):

```sql
CREATE TABLE audio_trends (
  id              UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  platform        TEXT NOT NULL,
  audio_id        TEXT NOT NULL,
  audio_name      TEXT NOT NULL,
  artist          TEXT,
  use_count       BIGINT DEFAULT 0,
  use_count_prev  BIGINT DEFAULT 0,
  trend_score     FLOAT DEFAULT 0,
  category        TEXT,
  region          TEXT DEFAULT 'US',
  first_seen_at   TIMESTAMPTZ DEFAULT NOW(),
  updated_at      TIMESTAMPTZ DEFAULT NOW(),
  UNIQUE(platform, audio_id)
);
CREATE INDEX audio_trends_score_idx ON audio_trends (trend_score DESC, updated_at DESC);
CREATE INDEX audio_trends_platform_idx ON audio_trends (platform, trend_score DESC);
```

### 2.2 How Audio Trend Scoring Works

Every time a spider collects audio data:

1. **Upsert the record:** If the audio already exists, update use_count.
2. **Calculate velocity:** `velocity = (use_count - use_count_prev) / hours_since_last_update`
3. **Boost for cross-platform:** If an audio appears on TikTok AND Instagram within
   24 hours, multiply the score by 1.5 (cross-platform = confirmed viral).
4. **Write to audio_trends table.**

---

## Part 3: Category Auto-Tagging

### 3.1 Phase 1.5 — Rule-Based Categorization

Add to the Processor, after keyword extraction:

```python
CATEGORY_KEYWORDS = {
    "tech":      ["AI", "model", "API", "code", "developer", "startup", "software",
                  "app", "cloud", "data", "machine learning"],
    "finance":   ["stock", "crypto", "bitcoin", "ETF", "investing", "market", "VC",
                  "funding", "revenue", "IPO", "inflation", "DeFi"],
    "creative":  ["design", "illustration", "art", "UI", "UX", "figma", "branding",
                  "typography", "motion", "animation", "3D"],
    "dance":     ["dance", "choreography", "reel", "challenge", "moves",
                  "routine", "viral dance", "hook", "transition"],
    "audio":     ["audio", "sound", "song", "music", "beat", "track", "artist",
                  "playlist", "album", "viral sound", "trending audio"],
    "lifestyle": ["fashion", "style", "aesthetic", "outfit", "beauty", "skincare",
                  "wellness", "fitness", "recipe", "travel", "photography"],
    "study":     ["research", "paper", "study", "learning", "education", "tutorial",
                  "course", "university", "science", "explained"],
}

def auto_categorize(keywords: list[str], title: str) -> str:
    text = (title + " " + " ".join(keywords)).lower()
    scores = {cat: 0 for cat in CATEGORY_KEYWORDS}
    for cat, terms in CATEGORY_KEYWORDS.items():
        for term in terms:
            if term.lower() in text:
                scores[cat] += 1
    best = max(scores, key=scores.get)
    return best if scores[best] > 0 else "general"
```

### 3.2 Database Change

Add category column to content_items (run in Neon SQL Editor):

```sql
ALTER TABLE content_items ADD COLUMN IF NOT EXISTS category TEXT DEFAULT 'general';
CREATE INDEX ci_category_idx ON content_items (category, created_at DESC);
```

### 3.3 Phase 2 — AI-Powered Classification

Replace rule-based with gpt-4o-mini for accurate categorization:

```python
response = openai.chat.completions.create(
    model="gpt-4o-mini",
    messages=[{
        "role": "user",
        "content": f"Classify this into one category.\n"
                   f"Categories: tech, finance, creative, dance, audio, lifestyle, study, general\n"
                   f"Title: {title}\nKeywords: {', '.join(keywords)}\n"
                   f"Return only the category name."
    }],
    max_tokens=10,
)
```

---

## Part 4: The Creator Dashboard Design

### Layout Structure

```
┌─────────────────────────────────────────────────────────────────┐
│  TREND RADAR                    [Search trends...]    [Settings] │
├─────────────────────────────────────────────────────────────────┤
│  Category Tags: [All] [Tech] [Finance] [Creative] [Dance]       │
│                 [Audio] [Design] [Lifestyle] [Study]             │
├─────────────────────────────────────────────────────────────────┤
│  Platform Filter: [All] [Instagram] [TikTok] [YouTube]          │
│                   [Pinterest] [Reddit] [HackerNews]              │
├──────────────────────────────────┬──────────────────────────────┤
│  TRENDING NOW (48h)              │  RISING (accelerating)        │
│  1. Apple Vision Pro  UP 82%    │  1. BookTok Challenge UP 320% │
│  2. Llama 3.1         UP 65%    │  2. Espresso Sound   UP 180%  │
│  3. #CoreAesthetic    UP 58%    │  3. #CleanGirl       UP 140%  │
├──────────────────────────────────┴──────────────────────────────┤
│  TRENDING AUDIO                                                  │
│  1. Espresso - Sabrina Carpenter  | TikTok: 2.4M | +340K/day   │
│  2. Original sound @user12345    | IG: 890K uses | +120K/day   │
│  3. TEXAS HOLD EM - Beyonce      | Cross-platform | +89K/day   │
├─────────────────────────────────────────────────────────────────┤
│  CONTENT OPPORTUNITIES                                           │
│  EARLY MOVER | BookTok Challenge | 12h old | Low competition   │
│  PEAK NOW    | Espresso Audio    | Max velocity 6h ago         │
│  FADING      | Apple Vision Pro  | Peaked 18h ago, cooling     │
└─────────────────────────────────────────────────────────────────┘
```

### Dashboard Sections to Build

**Section A: Global Trending Leaderboard**
Ranks all trends by score, across all platforms and categories.

**Section B: Trending Audio Panel**
Sourced from audio_trends table. Shows audio name, platform, use count, daily delta.

**Section C: Platform Cards**
One card per platform. Top 5 trends per platform. Click to filter main leaderboard.

**Section D: Category Tag Bar**
Horizontal scrollable tag bar. Selecting Dance filters every section.

**Section E: Content Opportunity Feed**
- Early Mover (green): Trend < 24h old, velocity rising, low saturation.
- Peak Now (orange): Maximum velocity right now.
- Fading (grey): Peaked more than 6 hours ago.

---

## Part 5: New API Endpoints to Add

```
GET /api/v1/trends/leaderboard?category=dance&platform=instagram&limit=20
GET /api/v1/audio/trending?platform=tiktok&limit=50
GET /api/v1/trends/{id}/platforms
GET /api/v1/trends/opportunities
GET /api/v1/platforms/instagram
GET /api/v1/platforms/tiktok
GET /api/v1/categories
```

---

## Part 6: Implementation Sequence

**Step 1: Complete Phase 1 Part 2 First (do this now)**
- Build Processor, Scorer, FastAPI, and basic dashboard.
- Do not add new sources yet.

**Step 2: Add Category Tagging to the Processor**
- Add auto_categorize() to the existing Processor.
- Add category column to Neon content_items.
- Estimated time: 2 hours.

**Step 3: Add Audio Trends Table and Audio Processor**
- Create audio_trends table in Neon.
- Build audio_processor.py.
- Add Trending Audio section to dashboard.

**Step 4: Add TikTok and YouTube Shorts Spiders**
- Add tiktok_spider.py using Playwright.
- Add youtube_shorts_spider.py using YouTube Data API.
- Register both in scheduler.py.

**Step 5: Add Instagram and Pinterest Spiders**
- Add instagram_spider.py using Playwright.
- Add pinterest_spider.py using public JSON endpoint.

**Step 6: Add Spotify and Twitter Spiders**
- Add spotify_spider.py using Spotify Web API.
- Add twitter_spider.py using Nitter RSS.

**Step 7: Redesign the Dashboard**
- Add platform filter tabs.
- Add category tag bar.
- Add Trending Audio panel.
- Add Content Opportunities feed.

**Step 8: Phase 2 (After 14+ Days of Data)**
- Add SBERT embedding to the Processor.
- Add HDBSCAN clustering to the Trend Engine.
- Replace rule-based auto_categorize() with GPT-4o-mini.

---

## Part 7: Required New Environment Variables

```env
# YouTube Data API (Step 4)
YOUTUBE_API_KEY=your_key_here

# Spotify Web API (Step 6)
SPOTIFY_CLIENT_ID=your_client_id
SPOTIFY_CLIENT_SECRET=your_client_secret

# OpenAI for GPT-4o-mini categorization (Step 8)
OPENAI_API_KEY=your_key_here

# Playwright configuration (Steps 4 and 5)
PLAYWRIGHT_HEADLESS=true
PLAYWRIGHT_TIMEOUT_MS=30000
```

---

## Summary Reference Card

| What | How | When |
|------|-----|-------|
| Processor writing to Neon | Build worker.py consumer loop | Phase 1 Part 2 — now |
| Category tagging | Rule-based keyword matching in Processor | After Phase 1 Part 2 done |
| Audio trends table | New Neon table + audio_processor.py | After category tagging |
| TikTok spider | Playwright headless browser | After audio trends |
| YouTube Shorts spider | YouTube Data API v3 | After audio trends |
| Instagram spider | Playwright headless browser | After TikTok working |
| Pinterest spider | Public JSON endpoint | After Instagram |
| Spotify spider | Spotify Web API | Parallel with Pinterest |
| Creator dashboard UI | Next.js with all sections | After all spiders added |
| AI categorization | GPT-4o-mini in Processor | Phase 2 start |
| SBERT + HDBSCAN | New clusterer service | Phase 2 (14+ days data) |
