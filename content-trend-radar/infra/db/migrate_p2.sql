-- infra/db/migrate_p2.sql
-- Phase 2 migration. All ADD/CREATE IF NOT EXISTS — safe to re-run.

-- Enable required extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE EXTENSION IF NOT EXISTS vector;

-- Create missing base tables if they do not exist
CREATE TABLE IF NOT EXISTS trend_clusters (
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

CREATE TABLE IF NOT EXISTS users (
  id            UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  email         TEXT UNIQUE NOT NULL,
  password_hash TEXT,
  name          TEXT,
  api_key       TEXT UNIQUE DEFAULT encode(gen_random_bytes(24), 'hex'),
  tier          TEXT DEFAULT 'free',
  created_at    TIMESTAMPTZ DEFAULT NOW(),
  last_active   TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS opportunities (
  id                UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  cluster_id        INTEGER,
  opportunity_type  TEXT,
  title             TEXT,
  description       TEXT,
  competition_level TEXT,
  urgency_hours     INTEGER,
  target_region     TEXT,
  score             FLOAT,
  created_at        TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS trend_forecasts (
  cluster_id      INTEGER,
  forecast_date   DATE NOT NULL,
  predicted_score FLOAT,
  lower_bound     FLOAT,
  upper_bound     FLOAT,
  confidence      FLOAT,
  created_at      TIMESTAMPTZ DEFAULT NOW(),
  PRIMARY KEY (cluster_id, forecast_date)
);

-- Indexes for embedder worker queue
CREATE INDEX IF NOT EXISTS ci_needs_embedding_idx
  ON content_items (needs_embedding, created_at DESC)
  WHERE needs_embedding = TRUE;

-- GIN indexes for opportunity engine queries
CREATE INDEX IF NOT EXISTS ci_topics_idx   ON content_items USING gin(topics);
CREATE INDEX IF NOT EXISTS ci_hashtags_idx ON content_items USING gin(hashtags);
CREATE INDEX IF NOT EXISTS ci_keywords_idx ON content_items USING gin(keywords);

-- Mark all existing items as needing embedding
UPDATE content_items SET needs_embedding = TRUE WHERE embedding IS NULL;

-- New sources in pipeline_health
INSERT INTO pipeline_health (source) VALUES
  ('instagram'), ('tiktok'), ('audio_tracker')
ON CONFLICT (source) DO NOTHING;

-- Drop old audio_trends table first to clean up migration_v2 schema differences
DROP TABLE IF EXISTS audio_trends CASCADE;

-- Audio trends table
CREATE TABLE IF NOT EXISTS audio_trends (
  id            SERIAL PRIMARY KEY,
  audio_name    TEXT NOT NULL,
  platform      TEXT NOT NULL,
  use_count     INTEGER DEFAULT 0,
  growth_rate   FLOAT DEFAULT 0,
  first_seen_at TIMESTAMPTZ DEFAULT NOW(),
  last_seen_at  TIMESTAMPTZ DEFAULT NOW(),
  sample_urls   TEXT[],
  UNIQUE(audio_name, platform)
);
CREATE INDEX IF NOT EXISTS audio_trends_platform_idx ON audio_trends (platform, last_seen_at DESC);
CREATE INDEX IF NOT EXISTS audio_trends_growth_idx   ON audio_trends (growth_rate DESC);

-- Cross-platform signal tracking
CREATE TABLE IF NOT EXISTS cross_platform_signals (
  id              SERIAL PRIMARY KEY,
  cluster_id      INTEGER REFERENCES trend_clusters(id) ON DELETE CASCADE,
  source_platform TEXT NOT NULL,
  target_platform TEXT NOT NULL,
  lag_hours       FLOAT,
  signal_strength FLOAT,
  detected_at     TIMESTAMPTZ DEFAULT NOW()
);

-- User alert preferences
CREATE TABLE IF NOT EXISTS user_alerts (
  id         SERIAL PRIMARY KEY,
  user_id    UUID REFERENCES users(id) ON DELETE CASCADE,
  keyword    TEXT NOT NULL,
  min_score  FLOAT DEFAULT 60.0,
  regions    TEXT[] DEFAULT '{}',
  platforms  TEXT[] DEFAULT '{}',
  is_active  BOOLEAN DEFAULT TRUE,
  created_at TIMESTAMPTZ DEFAULT NOW(),
  UNIQUE(user_id, keyword)
);

-- Sent alerts dedup log
CREATE TABLE IF NOT EXISTS sent_alerts (
  id         SERIAL PRIMARY KEY,
  user_id    UUID REFERENCES users(id) ON DELETE CASCADE,
  cluster_id INTEGER,
  alert_type TEXT,
  sent_at    TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS sent_alerts_user_idx ON sent_alerts (user_id, sent_at DESC);
