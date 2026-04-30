CREATE DATABASE source_db;
CREATE DATABASE warehouse_db;
CREATE DATABASE metabase;

\connect source_db

CREATE TABLE IF NOT EXISTS grammys_awards (
  award_id SERIAL PRIMARY KEY,
  award_year INT NOT NULL,
  category TEXT NOT NULL,
  nominee TEXT NOT NULL,
  artist TEXT,
  winner BOOLEAN NOT NULL DEFAULT FALSE,
  UNIQUE (award_year, category, nominee)
);

\connect warehouse_db

CREATE TABLE IF NOT EXISTS dim_artist (
  artist_key BIGSERIAL PRIMARY KEY,
  artist_name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dim_track (
  track_key BIGSERIAL PRIMARY KEY,
  track_name TEXT NOT NULL,
  artist_key BIGINT NOT NULL REFERENCES dim_artist(artist_key),
  UNIQUE (track_name, artist_key)
);

CREATE TABLE IF NOT EXISTS dim_award (
  award_key BIGSERIAL PRIMARY KEY,
  award_year INT NOT NULL,
  category TEXT NOT NULL,
  nominee TEXT NOT NULL,
  artist_name TEXT,
  winner BOOLEAN NOT NULL DEFAULT FALSE,
  UNIQUE (award_year, category, nominee)
);

CREATE TABLE IF NOT EXISTS fact_track_award (
  fact_id BIGSERIAL PRIMARY KEY,
  track_key BIGINT NOT NULL REFERENCES dim_track(track_key),
  award_key BIGINT NOT NULL REFERENCES dim_award(award_key),
  popularity NUMERIC,
  danceability NUMERIC,
  energy NUMERIC,
  load_ts TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (track_key, award_key)
);
