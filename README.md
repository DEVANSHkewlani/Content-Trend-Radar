# 📡 Content Trend Radar Workspace

Welcome to the **Content Trend Radar** workspace! This is an advanced, enterprise-grade creator intelligence platform that processes multi-platform social feeds, extracts semantic keywords, clusters items using vector embeddings, forecasts trends, detects opportunity gaps, and delivers insights via a FastAPI gateway and an interactive premium dashboard.

---

## 📂 Workspace Structure

The workspace is organized into three main directories:

| Directory | Purpose | Key Contents |
| :--- | :--- | :--- |
| 🚀 **[content-trend-radar/](file:///Users/devanshkewlani/iCloud%20Drive%20%28Archive%29/Desktop/PROJECTS/trend/content-trend-radar)** | Core Platform Source Code | FastAPI Gateway, 17 Ingestion Spiders, Vector Embedder, HDBSCAN Clusterer, Scorer, Prophet Forecaster, Opportunity Engine, and Dashboard UI. |
| 📖 **[work_guide/](file:///Users/devanshkewlani/iCloud%20Drive%20%28Archive%29/Desktop/PROJECTS/trend/work_guide)** | Platform Phase Build Guides | Detailed architectural specifications, implementation plans, schema changes, and stage-by-stage development steps for Phase 1, Phase 2, and Phase 3. |
| 🎨 **[html pages/](file:///Users/devanshkewlani/iCloud%20Drive%20%28Archive%29/Desktop/PROJECTS/trend/html%20pages)** | Static Prototypes & Mockups | Reference HTML templates, UI flows, and visualization mockups. |

---

## 🔍 System Architecture

The pipeline processes raw source feeds asynchronously, transforming unstructured text into structured creator-focused trends.

```mermaid
graph TD
    subgraph Spiders (content-trend-radar/services/collector)
        A[Instagram Reels] & B[TikTok Discover] & C[YouTube Shorts] & D[Google Trends] & E[Nitter/Reddit/HN/RSS]
    end

    subgraph Messaging & Storage
        F[(Redis stream: raw_events)]
        G[(MinIO Object Storage)]
    end

    subgraph Ingestion & Processing (content-trend-radar/services/processor)
        H[consumer.py]
        I[cleaner.py & normalizer.py]
        J[extractor.py: KeyBERT / spaCy]
        K[categorizer.py: Auto-tagging]
    end

    subgraph Relational Database
        L[(Postgres / TimescaleDB)]
    end

    subgraph Analytics & Scoring
        M[embedder worker: SBERT Embeddings]
        N[clusterer: HDBSCAN semantic clustering]
        O[trend_engine: Scorer / Velocity index]
        P[forecast_engine: Prophet 7-day forecast]
        Q[opportunity_engine: Regional gap analyzer]
    end

    subgraph Presentation
        R[api gateway: FastAPI / JWT Auth]
        S[dashboard: Premium Dark UI]
    end

    %% Flow connections
    A & B & C & D & E -->|RawEvent| F
    A & B & C & D & E -->|Archived Raw JSON| G
    F -->|Consumes stream| H
    H -->|Process text| I
    I -->|Keyphrase & Entities| J
    J -->|Creator Categories| K
    K -->|Insert/Deduplicate| L
    L -->|Retrieve items| M
    M -->|Write vectors| L
    L -->|Cluster items| N
    N -->|Update clusters| L
    L -->|Score trends| O
    O -->|Update trend scores| L
    L -->|Predict series| P
    P -->|Write forecasts| L
    L -->|Find gaps| Q
    Q -->|Write opportunities| L
    L -->|Query DB| R
    R -->|Serve JSON| S
```

---

## 📦 Features & Components

### 1. Ingestion Spiders (17 Sources)
Located in [content-trend-radar/services/collector/spiders/](file:///Users/devanshkewlani/iCloud%20Drive%20%28Archive%29/Desktop/PROJECTS/trend/content-trend-radar/services/collector/spiders), featuring:
- **Creators & Socials**: `instagram_spider.py` (Playwright-based explore scraper), `tiktok_spider.py` (Discover page crawler), `youtube_shorts_spider.py` & `youtube_rss_spider.py`, `pinterest_spider.py` (visual trend search).
- **Audio & Music**: `audio_tracker.py` (Spotify Viral charts + viral sound matches).
- **Developers & Tech**: `hackernews_spider.py`, `github_spider.py`, `stackoverflow_spider.py`, `arxiv_spider.py` (research papers).
- **Mainstream & Regional**: `google_trends_spider.py`, `nitter_spider.py` (Twitter/X feeds), `reddit_spider.py`, `wikipedia_spider.py`, `rss_spider.py` (generic blogs).

### 2. Processing Pipeline
- **Deduplication**: Every item generates a SHA-256 hash derived from the source and unique source ID. Prevents double-ingestion.
- **Auto-Categorization**: Categorizes articles/posts into target domains: `tech`, `finance`, `creative`, `dance`, `audio`, `lifestyle`, `study`.
- **Extraction**: Runs KeyBERT and spaCy to identify Named Entities (NER) and keyword tags.

### 3. Machine Learning & Forecasting
- **SBERT + HDBSCAN**: Dense vectors represent contextual topics. HDBSCAN dynamically defines semantic clusters without requiring manual topic definition.
- **Prophet Engine**: Forecaster fits daily engagement metrics and forecasts trajectory, providing lower and upper confidence margins.

---

## 📖 Build Logs & Step-by-Step Guides
For deep dives into the build iterations and architecture choices, reference these guides in the `work_guide/` directory:

1. **[Master Guide](file:///Users/devanshkewlani/iCloud%20Drive%20%28Archive%29/Desktop/PROJECTS/trend/work_guide/master_guide.html)**: Complete HTML overview of the system concepts, database setups, and algorithms.
2. **Phase 1 Ingestion**:
   - **[Phase 1 Part 1 Spec](file:///Users/devanshkewlani/iCloud%20Drive%20%28Archive%29/Desktop/PROJECTS/trend/work_guide/phase1_part1.md)**: Details on MinIO archiving, Reddit/HN/ArXiv spiders, and Redis streams.
   - **[Phase 1 Part 2 Spec](file:///Users/devanshkewlani/iCloud%20Drive%20%28Archive%29/Desktop/PROJECTS/trend/work_guide/phase1_part2.md)**: NLP parser integration, keyphrase extraction, and category tagging.
   - **[Phase 1 Part 2 Walkthrough](file:///Users/devanshkewlani/iCloud%20Drive%20%28Archive%29/Desktop/PROJECTS/trend/work_guide/walkthrough_v2.md)**: Verified pipeline logs and API output structures.
3. **Phase 2 Intelligence**:
   - **[Phase 2 Full Spec](file:///Users/devanshkewlani/iCloud%20Drive%20%28Archive%29/Users/devanshkewlani/iCloud%20Drive%20%28Archive%29/Desktop/PROJECTS/trend/work_guide/phase2_full.md)**: Implementation of SBERT embeddings, HDBSCAN semantic clustering, Playwright Instagram/TikTok scrapers, and the Opportunity Engine.
   - **[Creator Expansion Guide](file:///Users/devanshkewlani/iCloud%20Drive%20%28Archive%29/Desktop/PROJECTS/trend/work_guide/creator_expansion_guide.md)**: Roadmaps for transition from developer feeds to mainstream creator metrics.
4. **Phase 3 Scalability**:
   - **[Phase 3 Steps (Forecasting)](file:///Users/devanshkewlani/iCloud%20Drive%20%28Archive%29/Desktop/PROJECTS/trend/work_guide/phase3/p3_s1.md)**: Implementing Prophet time-series models for trend trajectory forecasting.
   - **[Phase 3 Steps (Regional & Audio)](file:///Users/devanshkewlani/iCloud%20Drive%20%28Archive%29/Desktop/PROJECTS/trend/work_guide/phase3/p3_s2.md)**: Per-country trend heatmaps, lag correlation, and Nitter/Pinterest spiders.
   - **[Phase 3 Steps (AI Briefs & Billing)](file:///Users/devanshkewlani/iCloud%20Drive%20%28Archive%29/Desktop/PROJECTS/trend/work_guide/phase3/p3_s3.md)**: GPT/Claude prompt templates for content briefs, export schemas, and Stripe subscription setup.

---

## 🚀 Getting Started & Setup

### Prerequisites
- **Python**: version `3.10` or higher.
- **Docker & Docker Compose**: installed and running.
- **Playwright Chromium**: installed (`playwright install chromium` inside your virtual environment).

---

### 1. Environment Configuration
Create a `.env` file inside the `content-trend-radar/` root directory. Use the structure below:

```bash
# Database (postgresql+asyncpg connection string)
DATABASE_URL=postgresql+asyncpg://trendradar:trendradar@localhost:5432/trendradar

# Redis Stream Broker
REDIS_URL=redis://:trendradar@localhost:6379/0

# Object Storage (MinIO Local S3)
R2_ENDPOINT_URL=http://localhost:9000
R2_ACCESS_KEY_ID=minioadmin
R2_SECRET_ACCESS_KEY=minioadmin
R2_BUCKET_NAME=trend-radar-raw
SKIP_ARCHIVER=0

# AI/LLM API Configuration
GROQ_API_KEY=your_groq_api_key
OPENAI_API_KEY=your_openai_api_key

# Reddit Scraper API (Optional)
REDDIT_CLIENT_ID=your_client_id
REDDIT_CLIENT_SECRET=your_client_secret
REDDIT_USER_AGENT=TrendRadar/1.0 by YourUsername

# Core Settings
ENVIRONMENT=development
LOG_LEVEL=INFO
SCORE_INTERVAL_MINUTES=15
```

---

### 2. Infrastructure Startup
Run the following command to bootstrap the storage, message queues, and DB services:
```bash
cd content-trend-radar/infra
docker-compose up -d
```
This spins up:
- **TimescaleDB** on port `5432`
- **Redis Server** on port `6379`
- **MinIO Console** on port `9001` (S3 API on `9000`)

---

### 3. Database Setup & Migrations
Before running the Python services, execute database schema setup and migrations. Inside `content-trend-radar/infra/db/`, run the migrations in order:

```bash
# Set up Python path and run migration scripts
cd ../..
export PYTHONPATH=$PYTHONPATH:$(pwd)/shared

# Run migration scripts sequentially
python content-trend-radar/infra/db/run_migration.py       # Phase 1 schema setup
python content-trend-radar/infra/db/run_migration_p2.py    # Phase 2 tables setup
```
You can also manually apply the SQL scripts against the database using any SQL client (TimescaleDB / PostgreSQL):
1. Apply `infra/db/init.sql`
2. Apply `infra/db/migration_v2.sql`
3. Apply `infra/db/migrate_p2.sql`
4. Apply `infra/db/migrate_p3.sql`

---

### 4. Local Package Installation
Create a virtual environment and register the `shared` module:
```bash
python -m venv .venv
source .venv/bin/activate
pip install -e content-trend-radar/shared
```

---

### 5. Launching the Services

Start the core backend microservices. You can launch them in separate terminal instances or build their Dockerfiles:

#### A. Ingestion Collector
Starts the schedule runner to invoke spiders periodically:
```bash
cd content-trend-radar/services/collector
pip install -r requirements.txt
playwright install chromium
python scheduler.py
```

#### B. Processing Consumer
Starts pulling from the Redis `raw_events` queue:
```bash
cd content-trend-radar/services/processor
pip install -r requirements.txt
python -m spacy download en_core_web_sm
python consumer.py
```

#### C. Vector Embedder Worker
Generates SBERT vectors for database rows:
```bash
cd content-trend-radar/services/embedder
pip install -r requirements.txt
python worker.py
```

#### D. HDBSCAN Clusterer Daemon
Performs clustering and tags clusters using the LLM:
```bash
cd content-trend-radar/services/clusterer
pip install -r requirements.txt
python clusterer.py
```

#### E. Scorer Engine
Computes velocity and composite scores for trends:
```bash
cd content-trend-radar/services/trend_engine
pip install -r requirements.txt
python scorer.py
```

#### F. Forecast Engine
Runs Prophet to extrapolate historical values:
```bash
cd content-trend-radar/services/forecast_engine
pip install -r requirements.txt
python forecaster.py
```

#### G. Opportunity Engine
Identifies geo-lag opportunities:
```bash
cd content-trend-radar/services/opportunity_engine
pip install -r requirements.txt
python engine.py
```

#### H. API Gateway
Launches the FastAPI backend and serves the frontend dashboard statically:
```bash
cd content-trend-radar/services/api
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

---

## 📊 Interactive Dashboard

Once the FastAPI server is running, the responsive creator dashboard is statically served.

- **Dashboard UI URL**: [http://localhost:8000/landing.html](http://localhost:8000/landing.html) (or simply [http://localhost:8000/](http://localhost:8000/))
- **Interactive Pages Available**:
  - `landing.html`: Landing and value presentation page.
  - `login.html` & `profile.html`: User tier profiles, JWT keys, and auth management.
  - `trend.html`: Main trend discovery leaderboard (filter by category/platform).
  - `predictions.html`: Forecaster graphs and trend predictions.
  - `opportunities.html`: Regional gap analysis lists.
  - `audio.html`: Spotify/TikTok/Shorts unified audio trend tracker.

---

## 🔑 API Documentation

FastAPI automatically documents and tests all paths:
- **Swagger Documentation**: [http://localhost:8000/docs](http://localhost:8000/docs)
- **ReDoc Documentation**: [http://localhost:8000/redoc](http://localhost:8000/redoc)

### Core API Summary
- **Auth**: `/api/v1/auth/register`, `/api/v1/auth/login`, `/api/v1/auth/login-otp/verify`
- **Leaderboard**: `/api/v1/trends/leaderboard` (supports `category`, `platform`, and `status` query filters)
- **Details**: `/api/v1/trends/detail/{trend_id}`
- **Opportunities**: `/api/v1/opportunities/`
- **Forecasts**: `/api/v1/forecasts/` (returns lower/upper predicted curves)
- **Audio Trends**: `/api/v1/trends/audio`
- **Regional Heatmap**: `/api/v1/regional/`
- **Briefs**: `/api/v1/briefs/` (generates AI reports per trend or opportunity)

---

## 🧪 Verification & Logs

To ensure the pipelines are actively working, check DB state and log lines:

1. **Verify Redis stream elements**:
   ```bash
   redis-cli -a trendradar XRANGE raw_events - + LIMIT 5
   ```
2. **Count ingested items in PostgreSQL**:
   ```sql
   SELECT source, COUNT(*) FROM content_items GROUP BY source;
   ```
3. **Verify scored trends output**:
   ```sql
   SELECT label, trend_score, status FROM trend_scores ORDER BY trend_score DESC LIMIT 10;
   ```
