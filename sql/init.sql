-- sql/init.sql

-- create airflow metadata database
CREATE DATABASE airflow_db;
GRANT ALL PRIVILEGES ON DATABASE airflow_db TO opendota;

-- schemas
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

-- pipeline state (watermark table)
CREATE TABLE IF NOT EXISTS public.pipeline_state (
    key VARCHAR(100) PRIMARY KEY,
    value BIGINT,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

INSERT INTO public.pipeline_state (key, value)
VALUES ('last_match_id', 0)
ON CONFLICT DO NOTHING;

-- raw heroes (truncate & reload per run)
CREATE TABLE IF NOT EXISTS raw.heroes (
    hero_id INTEGER,
    name VARCHAR(100),
    localized_name VARCHAR(100),
    primary_attr VARCHAR(10),
    attack_type VARCHAR(20),
    roles TEXT[],
    ingested_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- raw matches (append-only, deduped by match_id)
CREATE TABLE IF NOT EXISTS raw.matches (
    match_id BIGINT PRIMARY KEY,
    start_time TIMESTAMP WITH TIME ZONE,
    duration INTEGER,
    radiant_win BOOLEAN,
    game_mode INTEGER,
    patch INTEGER,
    avg_mmr INTEGER,
    lobby_type INTEGER,
    radiant_team INTEGER[],
    dire_team INTEGER[],
    ingested_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);