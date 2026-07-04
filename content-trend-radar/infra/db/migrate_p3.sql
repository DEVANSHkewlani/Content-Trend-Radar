-- Phase 3 Migration. All additive — safe to re-run.

-- Brief request log
CREATE TABLE IF NOT EXISTS trend_briefs (
  id             UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  user_id        UUID REFERENCES users(id) ON DELETE CASCADE,
  cluster_id     INTEGER REFERENCES trend_clusters(id) ON DELETE SET NULL,
  opportunity_id UUID REFERENCES opportunities(id) ON DELETE SET NULL,
  brief_type     TEXT NOT NULL,
    -- 'trend_brief' | 'opportunity_brief' | 'audio_brief'
  content        TEXT NOT NULL,
  model_used     TEXT DEFAULT 'claude-sonnet-4-6',
  input_tokens   INTEGER DEFAULT 0,
  output_tokens  INTEGER DEFAULT 0,
  created_at     TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS briefs_user_idx    ON trend_briefs (user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS briefs_cluster_idx ON trend_briefs (cluster_id, created_at DESC);

-- Usage metering
CREATE TABLE IF NOT EXISTS usage_events (
  id         SERIAL PRIMARY KEY,
  user_id    UUID REFERENCES users(id) ON DELETE CASCADE,
  event_type TEXT NOT NULL,   -- 'api_call' | 'brief_generated' | 'export'
  endpoint   TEXT,
  created_at TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS usage_user_idx ON usage_events (user_id, created_at DESC);

-- Regional trend scores (hourly snapshot per cluster × region)
CREATE TABLE IF NOT EXISTS regional_trend_scores (
  cluster_id        INTEGER REFERENCES trend_clusters(id) ON DELETE CASCADE,
  region            TEXT NOT NULL,
  scored_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  item_count        INTEGER DEFAULT 0,
  trend_score       FLOAT DEFAULT 0,
  first_mover_score FLOAT DEFAULT 0,
  PRIMARY KEY (cluster_id, region, scored_at)
);
CREATE INDEX IF NOT EXISTS rts_region_idx
  ON regional_trend_scores (region, trend_score DESC, scored_at DESC);

-- trend_forecasts extra columns (table exists from P1)
ALTER TABLE trend_forecasts ADD COLUMN IF NOT EXISTS model_version TEXT DEFAULT 'prophet-v1';

-- New sources
INSERT INTO pipeline_health (source) VALUES
  ('pinterest'), ('stackoverflow'), ('nitter')
ON CONFLICT (source) DO NOTHING;
