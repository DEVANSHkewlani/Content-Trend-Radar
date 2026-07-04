-- infra/db/init.sql

CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;
CREATE EXTENSION IF NOT EXISTS vector;           -- pgvector
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ── raw_events: append-only archive ──────────────────────────────────────
-- Never modified after insert. Permanent record of everything collected.
CREATE TABLE raw_events (
  id            UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  source        TEXT NOT NULL,
  source_id     TEXT,
  content_hash  TEXT UNIQUE NOT NULL,   -- SHA256(source+source_id), dedup key
  raw_json      JSONB NOT NULL,
  r2_path       TEXT,                   -- path in Cloudflare R2
  fetched_at    TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX raw_events_source_idx ON raw_events (source, fetched_at DESC);

-- ── content_items: cleaned, normalized, embedded items ───────────────────
CREATE TABLE content_items (
  id                    UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  raw_event_id          UUID REFERENCES raw_events(id),
  source                TEXT NOT NULL,
  source_id             TEXT,
  content_type          TEXT DEFAULT 'article',  -- 'article'|'short'|'reel'|'post'
  url                   TEXT,
  title                 TEXT,
  body_text             TEXT,
  author                TEXT,
  language              TEXT DEFAULT 'en',        -- ISO 639-1
  region                TEXT,                     -- ISO 3166-1 country code
  engagement_raw        JSONB,
  engagement_normalized INTEGER DEFAULT 0,        -- 0–1000 percentile rank per source
  keywords              TEXT[],
  topics                TEXT[],
  hashtags              TEXT[],
  embedding             vector(384),              -- SBERT 384-dim (Phase 2)
  embedding_model       TEXT,
  cluster_id            INTEGER,                  -- set by clusterer (Phase 2)
  needs_embedding       BOOLEAN DEFAULT FALSE,
  published_at          TIMESTAMPTZ,
  created_at            TIMESTAMPTZ DEFAULT NOW(),
  UNIQUE(source, source_id)
);
SELECT create_hypertable('content_items', 'created_at');

-- CRITICAL: without this, cosine similarity queries do full table scans
-- Add now even though embeddings are Phase 2 — adding later on a live table is painful
CREATE INDEX ci_embedding_idx ON content_items
  USING hnsw (embedding vector_cosine_ops)
  WITH (m = 16, ef_construction = 64);

CREATE INDEX ci_cluster_idx  ON content_items (cluster_id, created_at DESC);
CREATE INDEX ci_source_idx   ON content_items (source, created_at DESC);
CREATE INDEX ci_lang_idx     ON content_items (language, created_at DESC);
CREATE INDEX ci_type_idx     ON content_items (content_type, created_at DESC);

-- ── trend_clusters (Phase 2 — table exists but stays empty in P1) ─────────
CREATE TABLE trend_clusters (
  id            SERIAL PRIMARY KEY,
  label         TEXT,
  category      TEXT,
  item_count    INTEGER DEFAULT 0,
  source_list   TEXT[],
  centroid      vector(384),
  top_keywords  TEXT[],
  first_seen_at TIMESTAMPTZ DEFAULT NOW(),
  last_seen_at  TIMESTAMPTZ DEFAULT NOW(),
  is_active     BOOLEAN DEFAULT TRUE
);

-- ── trend_scores: one row per keyword-group per 15 min ───────────────────
-- In Phase 1 we score keyword groups, not HDBSCAN clusters.
-- cluster_id here maps to a simple keyword-based grouping.
CREATE TABLE trend_scores (
  cluster_id       INTEGER,
  scored_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  item_count       INTEGER,
  engagement       BIGINT,
  velocity         FLOAT,
  momentum         FLOAT,
  source_diversity FLOAT,
  trend_score      FLOAT,
  status           TEXT DEFAULT 'emerging',
  label            TEXT,                    -- human-readable trend name
  sources          TEXT[],                  -- which platforms this appeared on
  PRIMARY KEY (cluster_id, scored_at)
);
SELECT create_hypertable('trend_scores', 'scored_at');

-- ── keyword_groups: simple P1 alternative to clustering ──────────────────
-- Maps keyword → group_id. Built by trend engine from top keywords in content_items.
CREATE TABLE keyword_groups (
  id          SERIAL PRIMARY KEY,
  keywords    TEXT[],
  label       TEXT,
  created_at  TIMESTAMPTZ DEFAULT NOW()
);

-- ── opportunities (Phase 2+) ─────────────────────────────────────────────
CREATE TABLE opportunities (
  id                UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  cluster_id        INTEGER,
  opportunity_type  TEXT,
  title             TEXT,
  description       TEXT,
  competition_level TEXT,
  urgency_hours     INTEGER,
  target_region     TEXT,
  score             FLOAT,
  recommended_format TEXT,
  target_hook       TEXT,
  action_blueprint  TEXT,
  niche             TEXT,
  created_at        TIMESTAMPTZ DEFAULT NOW()
);

-- ── trend_forecasts (Phase 3+) ───────────────────────────────────────────
CREATE TABLE trend_forecasts (
  cluster_id      INTEGER,
  forecast_date   DATE NOT NULL,
  predicted_score FLOAT,
  lower_bound     FLOAT,
  upper_bound     FLOAT,
  confidence      FLOAT,
  created_at      TIMESTAMPTZ DEFAULT NOW(),
  PRIMARY KEY (cluster_id, forecast_date)
);

-- ── users ─────────────────────────────────────────────────────────────────
CREATE TABLE users (
  id            UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  email         TEXT UNIQUE NOT NULL,
  password_hash TEXT,
  name          TEXT,
  api_key       TEXT UNIQUE DEFAULT encode(gen_random_bytes(24), 'hex'),
  tier          TEXT DEFAULT 'free',
  created_at    TIMESTAMPTZ DEFAULT NOW(),
  last_active   TIMESTAMPTZ
);

-- ── pipeline_health: per-source status, visible from day one ─────────────
CREATE TABLE pipeline_health (
  source        TEXT PRIMARY KEY,
  last_run_at   TIMESTAMPTZ,
  items_fetched INTEGER DEFAULT 0,
  status        TEXT DEFAULT 'pending',   -- 'pending'|'ok'|'warn'|'error'
  error_msg     TEXT,
  updated_at    TIMESTAMPTZ DEFAULT NOW()
);

INSERT INTO pipeline_health (source) VALUES
  ('hackernews'),
  ('reddit'),
  ('rss'),
  ('youtube_rss'),
  ('google_trends'),
  ('github'),
  ('product_hunt'),
  ('arxiv'),
  ('wikipedia');
