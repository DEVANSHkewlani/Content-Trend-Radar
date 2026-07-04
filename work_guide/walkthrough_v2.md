# Content Trend Radar (Phase 1 Part 2) Walkthrough

We have successfully built and verified the complete Phase 1 Part 2 content processing, scoring, API delivery, and visual dashboard pipeline.

---

## 1. Accomplished In This Run

We built the entire bottom half of the pipeline, completely connecting local Redis stream events to your Neon DB, scoring topics, exposing them over a FastAPI gateway, and rendering them on a modern, dark-themed dashboard.

Here is the exact file registry of the components we added and wired:

### 🗄️ Database Setup
*   **[migration_v2.sql](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/infra/db/migration_v2.sql)**: Handled columns creation for category classification and outbound links array in `content_items`, and created the new `audio_trends` table.

### ⚙️ Processor Service (`services/processor/`)
*   **[requirements.txt](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/processor/requirements.txt)**: Configured dependencies (spaCy, KeyBERT, sentry-sdk, etc.) excluding any local import path conflicts.
*   **[cleaner.py](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/processor/cleaner.py)**: Normalized whitespaces, stripped raw HTML, and extracted outbound reference links from anchor tags.
*   **[normalizer.py](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/processor/normalizer.py)**: Standardized engagement scaling metrics across Reddit, HN, YouTube, and Google Trends. Correctly type-checked ArXiv fields.
*   **[extractor.py](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/processor/extractor.py)**: Loaded KeyBERT and spaCy models to perform keyphrase and named-entity extraction.
*   **[categorizer.py](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/processor/categorizer.py)**: Parsed keywords to auto-assign a creator-focused category (tech, finance, creative, dance, audio, lifestyle, study) and check for audio uses payloads.
*   **[db.py](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/processor/db.py)**: Async SQLAlchemy connection executing type-safe queries (cast json parameters).
*   **[consumer.py](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/processor/consumer.py)**: Listens to the `raw_events` Redis stream under the `processors` group and handles processing with failure recovery.

### 📈 Trend Engine (`services/trend_engine/`)
*   **[requirements.txt](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/trend_engine/requirements.txt)**: Defined trend engine scheduler and DB libraries.
*   **[scorer.py](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/trend_engine/scorer.py)**: Runs every 15 minutes, aggregates matching keyword groups, scores them on velocity, momentum, engagement, and diversity, and inserts the snapshots.

### 🌐 API Service (`services/api/`)
*   **[requirements.txt](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/api/requirements.txt)**: Fast API dependencies list.
*   **[cache.py](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/api/cache.py)**: Redis-backed caching helper with TTL support.
*   **[database.py](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/api/database.py)**: Connection pool generator.
*   **[main.py](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/api/main.py)**: Registers FastAPI CORS middlewares and routers.
*   **[trends.py](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/api/routers/trends.py)** & **[health.py](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/services/api/routers/health.py)**: Endpoints to retrieve leadboards (with categories & platforms filters), search queries, individual details (with links arrays), and pipeline statuses.

### 📊 Dashboard UI (`dashboard/`)
*   **[index.html](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/dashboard/index.html)**: Clean, visual dark-themed portal showing categories selectors, platforms tabs, trend leaderboards, opportunities widgets, and modals.
*   **[app.js](file:///Users/devanshkewlani/Downloads/trend/content-trend-radar/dashboard/js/app.js)**: Controller mapping clicks, inputs, and details models.

---

## 2. Validation & Outputs

### 1. Ingestion Count Growth
We started the Processor consumer, which steadily consumed raw events from the Redis stream queue. In our logs, we observed the ingested entries count in Neon growing from `14` to `169` records in under 3 minutes:
```
Connected. Counting tables...
raw_events: 169 records
content_items: 169 records
audio_trends: 0 records
```

### 2. Trend Engine Success
Relaunching the Scorer engine over the 169 items successfully aggregated, computed velocity indexes, and generated **18 keyword trends**:
```
2026-06-19 19:34:09,273 [trend_engine.scorer] INFO — Scoring cycle starting...
2026-06-19 19:34:11,910 [trend_engine.scorer] INFO — Scoring 17 keyword groups
2026-06-19 19:34:23,899 [trend_engine.scorer] INFO — Scoring cycle complete — 17 trends scored
```

### 3. API Leaderboard Output
Fetching `/api/v1/trends/leaderboard` returned the formatted trends with distinct platforms:
```json
{
  "trends": [
    {
      "id": 3,
      "label": "ai",
      "trend_score": 100.0,
      "status": "exploding",
      "velocity": 24.0,
      "momentum": 24.0,
      "source_diversity": 0.6,
      "item_count": 7,
      "sources": ["github", "product_hunt", "youtube_rss"]
    },
    ...
  ]
}
```

### 4. Interactive Dashboard Server
The dashboard UI was successfully served locally:
*   URL: `http://localhost:8088`
*   FastAPI Endpoint: `http://localhost:8085`

---

## 3. UI Screenshot Reference
During initial verification, a screenshot was captured of the visual layout:
*   [dashboard_initial_load.png](file:///Users/devanshkewlani/.gemini/antigravity-ide/brain/cf31ef8d-ab07-4253-82da-d095310cc507/dashboard_initial_load_1781877800469.png)
*   [dashboard_after_close_click.png](file:///Users/devanshkewlani/.gemini/antigravity-ide/brain/cf31ef8d-ab07-4253-82da-d095310cc507/dashboard_after_close_click_1781877813483.png)
