-- Add categories and links to content items
ALTER TABLE content_items 
  ADD COLUMN IF NOT EXISTS category TEXT DEFAULT 'general',
  ADD COLUMN IF NOT EXISTS links TEXT[] DEFAULT '{}';

CREATE INDEX IF NOT EXISTS ci_category_idx ON content_items (category, created_at DESC);
CREATE INDEX IF NOT EXISTS ci_published_at_idx ON content_items (published_at DESC);

-- Create the audio trends table
CREATE TABLE IF NOT EXISTS audio_trends (
  id              UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  platform        TEXT NOT NULL,
  audio_id        TEXT NOT NULL,
  audio_name      TEXT NOT NULL,
  artist          TEXT DEFAULT '',
  use_count       BIGINT DEFAULT 0,
  use_count_prev  BIGINT DEFAULT 0,
  trend_score     FLOAT DEFAULT 0,
  category        TEXT DEFAULT 'audio',
  region          TEXT DEFAULT 'US',
  first_seen_at   TIMESTAMPTZ DEFAULT NOW(),
  updated_at      TIMESTAMPTZ DEFAULT NOW(),
  UNIQUE(platform, audio_id)
);
CREATE INDEX IF NOT EXISTS audio_trends_score_idx ON audio_trends (trend_score DESC, updated_at DESC);
CREATE INDEX IF NOT EXISTS audio_trends_platform_idx ON audio_trends (platform, trend_score DESC);
